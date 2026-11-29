package napp

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	configboot "nasa/config-boot"
	"nasa/nalog"
	"nasa/naml"
	"nasa/nanacos"
)

var ErrConfigSourceInvalid = errors.New("napp: invalid configuration source or candidate")
var ErrConfigSourceRestartRequired = errors.New("napp: configuration source authority changed; restart required")

// FileConfigSource 冻结应用启动时的来源合同，不能由后续配置扩大导入或控制权限。
// 使用后不可复制；可并发读取候选，不创建后台任务、不接管借入根，也不发布业务配置。
type FileConfigSource struct {
	loader            *naml.FileConfigLoader
	imports           []naml.ImportEntry
	authority         map[string]any
	nacos             bool
	remote            naml.RemoteImportSource
	nacosRPC          atomic.Pointer[nanacos.ConfigRPC]
	nacosPlan         *configboot.NacosImportPlan
	application       map[string]any
	id                uint64
	faults            [3][8]nalog.EventGate
	observationMu     sync.Mutex
	observation       ConfigObservation
	observedDigest    [32]byte
	observationFaults [10]nalog.EventGate
}

// FileConfigCandidate 关联完整配置候选与授予来源资格的实例，不代表组件已经应用。
type FileConfigCandidate struct {
	source *FileConfigSource
	config *naml.FileConfig
}

// NewFileConfigSource 业务作用：在应用启动时冻结控制字段及有序导入，成功完成同次来源装配后交付初始候选。
// 参数说明：
// - ctx：引导读取、控制字段求值、完整装配及交付边界的取消和期限。
// - loader：宿主已固定根、环境、profile、权限及容量的加载器，借入根必须覆盖全部实际调用期间。
// 返回：冻结来源实例和完整初始候选；失败时两者均为空，不启动监听或应用资源。
func NewFileConfigSource(ctx context.Context, loader *naml.FileConfigLoader) (*FileConfigSource, *FileConfigCandidate, error) {
	return newFileConfigSource(ctx, loader, false, nil, nil)
}

// NacosConfigClientFactory 用已通过本地权威门禁的连接参数借入配置客户端。
// 回调负责实际认证、客户端作用域及网络生命周期，停用时不会被调用。
type NacosConfigClientFactory func(context.Context, configboot.NacosBootstrap) (*nanacos.ConfigClient, error)

// NewNacosFileConfigSource 业务作用：在应用固定来源合同内启用严格 Nacos 首拉及同一连接的后续候选重建。
// 参数说明：
// - ctx：本地启动、借入连接、获取完整文档及交付初始候选的取消和期限。
// - loader：已经冻结本地主文件、环境和导入权限的加载器。
// - connect：启用且本地引导证据有效后借入客户端的回调，客户端必须覆盖来源实际调用期间。
// 返回：可以交给应用重载器的来源实例和完整候选；启动失败时两者均为空，停用时只装配本地来源。
func NewNacosFileConfigSource(ctx context.Context, loader *naml.FileConfigLoader, connect NacosConfigClientFactory) (*FileConfigSource, *FileConfigCandidate, error) {
	return newFileConfigSource(ctx, loader, true, connect, nil)
}

// NacosConfigRPCFactory 用本地确立的连接选项借入原生 Nacos 配置会话。
// 回调负责宿主授权和会话寿命，停用时不会被调用。
type NacosConfigRPCFactory func(context.Context, configboot.NacosBootstrap) (*nanacos.ConfigRPC, error)

// NewNacosRPCFileConfigSource 业务作用：从同一原生配置会话取得启动与后续配置，绑定冻结引用到应用来源。
// 参数说明：
// - ctx：本次引导检查、借入会话与实际首拉的取消和期限。
// - loader：由宿主固定引导文件、环境及来源权限的加载器。
// - connect：用本地连接配置取得已登记的原生会话，会话须覆盖来源和观察者的实际寿命。
// 返回：固定来源和完整首拉候选；停用时只读取本地配置，任一失败时不交付实例。
func NewNacosRPCFileConfigSource(ctx context.Context, loader *naml.FileConfigLoader, connect NacosConfigRPCFactory) (*FileConfigSource, *FileConfigCandidate, error) {
	return newFileConfigSource(ctx, loader, true, nil, connect)
}

// newFileConfigSource 业务作用：在首拉之前固定同次引导合同并建立独立的初始观察。
// 参数说明：
// - ctx：引导、来源读取及交付的取消和期限。
// - loader：受信来源加载器。
// - strictNacos：是否按本地 Nacos 开关执行严格远端引导。
// - connect：仅供已启用的严格引导借入客户端，来源取得后由同一实例复用。
// - connectRPC：借入原生配置会话及其身份，用于冻结读取和后续订阅。
// 返回：独立来源及完整初始候选；未通过任何门禁的来源不会交给应用。
func newFileConfigSource(ctx context.Context, loader *naml.FileConfigLoader, strictNacos bool, connect NacosConfigClientFactory, connectRPC NacosConfigRPCFactory) (result *FileConfigSource, candidate *FileConfigCandidate, err error) {
	source := &FileConfigSource{
		loader: loader,
		nacos:  strictNacos,
		id:     applicationSequence.Add(1),
	}
	defer func() {
		source.observeConfigSource(0, candidate != nil, err)
	}()
	if ctx == nil || loader == nil {
		return nil, nil, ErrConfigSourceInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	prepared, boot, err := source.prepare(ctx)
	if err != nil {
		return nil, nil, err
	}
	prepared, err = prepareProviderControls(ctx, prepared)
	if err != nil {
		return nil, nil, err
	}
	selected, err := prepared.SelectPresent(ctx, []string{"yml", "nacos", "secret_providers"})
	if err != nil {
		return nil, nil, err
	}
	// 在任何导入正文读取之前冻结来源权威；失败的启动不会向调用者发布这个实例。
	source.imports = prepared.Imports().Entries()
	source.authority = selected.Values()
	if boot.Enabled {
		if err := boot.ValidateConnectionEnabled(); err != nil {
			return nil, nil, err
		}
		if connect == nil && connectRPC == nil {
			return nil, nil, ErrConfigSourceInvalid
		}
		// 应用启动约束必须来自本地主文件和 profile，不能由首拉材料改变。
		selected, err := prepared.SelectPresent(ctx, []string{"application"})
		if err != nil {
			return nil, nil, err
		}
		source.application = selected.Values()
		defaults := boot.ImportDefaults()
		if connectRPC != nil {
			source.nacosPlan, err = configboot.NewNacosImportPlan(prepared.Imports(), defaults)
			if err != nil {
				return nil, nil, err
			}
		}
		source.remote = func(ctx context.Context, plan *naml.ImportPlan) ([]naml.RemoteImportDocument, error) {
			// FinishRemote 在进入回调前复验原引导身份，避免为已失效计划借入连接。
			if connectRPC != nil {
				client, err := connectRPC(ctx, boot)
				if err != nil {
					return nil, err
				}
				if client == nil {
					return nil, ErrConfigSourceInvalid
				}
				source.nacosRPC.Store(client)
				source.remote = source.readNacos
				return source.remote(ctx, plan)
			}
			client, err := connect(ctx, boot)
			if err != nil {
				return nil, err
			}
			read, err := configboot.NewNacosImportSource(client, defaults)
			if err != nil {
				return nil, err
			}
			source.remote = read
			return read(ctx, plan)
		}
	}
	loaded, err := source.finish(ctx, prepared, nil)
	if err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	// 完整初始来源先形成独立观察事实，业务视图和组件资源仍未由本入口发布。
	source.observedDigest = loaded.SourceFingerprint().Digest()
	source.observation = configObservation(source.id, 1, loaded)
	return source, &FileConfigCandidate{
		source: source,
		config: loaded,
	}, nil
}

// Load 业务作用：沿同一环境和来源合同重新装配完整候选，删除的业务值不会从旧候选补回。
// 参数说明：
// - ctx：本次引导、权限比较、实际来源读取及完整求值的取消和期限。
// 返回：同实例来源合同允许的完整候选；合法控制声明变化返回 ErrConfigSourceRestartRequired，失败不改变启动合同。
func (s *FileConfigSource) Load(ctx context.Context) (result *FileConfigCandidate, err error) {
	if s == nil {
		observeInvalidConfigSource()
		return nil, ErrConfigSourceInvalid
	}
	defer func() {
		s.observeConfigSource(1, result != nil, err)
	}()
	if ctx == nil {
		return nil, ErrConfigSourceInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	prepared, err := s.prepareCurrent(ctx)
	if err != nil {
		return nil, err
	}
	loaded, err := s.finish(ctx, prepared, nil)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &FileConfigCandidate{
		source: s,
		config: loaded,
	}, nil
}

// prepareCurrent 业务作用：在任何后续读取或新增订阅前核对启动冻结的导入、连接和应用权威。
// 参数说明：
// - ctx：本地准备和固定声明比较的取消与期限。
// 返回：同一权限下已准备的本地证据，任何合法权威变化均要求重启。
func (s *FileConfigSource) prepareCurrent(ctx context.Context) (*naml.PreparedFileConfig, error) {
	if ctx == nil || s.loader == nil || s.authority == nil {
		return nil, ErrConfigSourceInvalid
	}
	prepared, _, err := s.prepare(ctx)
	if err != nil {
		return nil, err
	}
	allowed, err := sameConfigImports(ctx, s.imports, prepared.Imports().Entries())
	if err != nil {
		return nil, err
	}
	// 新导入不能借合法语法取得读取资格；先拒绝变化，再考虑任何新来源的正文。
	if !allowed {
		return nil, ErrConfigSourceRestartRequired
	}
	prepared, err = prepareProviderControls(ctx, prepared)
	if err != nil {
		return nil, err
	}
	selected, err := prepared.SelectPresent(ctx, []string{"yml", "nacos", "secret_providers"})
	if err != nil {
		return nil, err
	}
	allowed, err = sameConfigAuthority(ctx, s.authority, selected.Values())
	if err != nil {
		return nil, err
	}
	// 模式、信任材料及控制声明同样属于冻结权威，不能在旧订阅或资源下静默安装新权限。
	if !allowed {
		return nil, ErrConfigSourceRestartRequired
	}
	if s.application != nil {
		selected, err := prepared.SelectPresent(ctx, []string{"application"})
		if err != nil {
			return nil, err
		}
		allowed, err := sameConfigAuthority(ctx, s.application, selected.Values())
		if err != nil {
			return nil, err
		}
		// 本地启动约束发生变化时，现有连接和业务运行时不能接管新配置。
		if !allowed {
			return nil, ErrConfigSourceRestartRequired
		}
	}
	return prepared, nil
}

// WatchNacos 业务作用：在应用首拉使用的原生会话上订阅已冻结的同一有序来源。
// 参数说明：
// - ctx：订阅就绪以及后续整组观察的取消上下文。
// 返回：与启动范围一致的完整观察者；未使用原生会话的来源返回 ErrConfigSourceInvalid，宿主须关闭返回的观察者。
func (s *FileConfigSource) WatchNacos(ctx context.Context) (*nanacos.ConfigBundleWatch, error) {
	if s == nil || s.nacosPlan == nil {
		return nil, ErrConfigSourceInvalid
	}
	rpc := s.nacosRPC.Load()
	if rpc == nil {
		return nil, ErrConfigSourceInvalid
	}
	// 重新登记具有远端副作用，只有本地权威仍与启动相同才可在该会话上建立监听。
	if _, err := s.prepareCurrent(ctx); err != nil {
		return nil, err
	}
	return rpc.WatchMany(ctx, s.nacosPlan.References())
}

// readNacos 业务作用：沿应用已经验证的不可变有序引用读取本轮原生配置。
// 参数说明：
// - ctx：完整组读取与装配前匹配的期限。
// 返回：来自本轮选定物理会话的完整材料；会话变化期间旧调用保留自己已经借入的上下文。
func (s *FileConfigSource) readNacos(ctx context.Context, _ *naml.ImportPlan) ([]naml.RemoteImportDocument, error) {
	rpc := s.nacosRPC.Load()
	bundle, err := rpc.FetchMany(ctx, s.nacosPlan.References())
	if err != nil {
		return nil, err
	}
	return s.nacosPlan.RemoteDocuments(ctx, bundle)
}

// loadWatchedNacos 业务作用：让同一应用原生监听已确认的完整包进入现有本地来源门禁和配置装配。
// 参数说明：
// - ctx：本地权威复核、完整解码、求值和来源复验的取消与期限。
// - bundle：该来源原生观察者本轮成功取得的配置组。
// 返回：完整候选；本地启动权威改变或材料身份不匹配时拒绝，不再次访问配置服务。
func (s *FileConfigSource) loadWatchedNacos(ctx context.Context, bundle nanacos.ConfigBundle) (result *FileConfigCandidate, err error) {
	defer func() {
		s.observeConfigSource(1, result != nil, err)
	}()
	prepared, err := s.prepareCurrent(ctx)
	if err != nil {
		return nil, err
	}
	loaded, err := s.finish(ctx, prepared, func(ctx context.Context, _ *naml.ImportPlan) ([]naml.RemoteImportDocument, error) {
		return s.nacosPlan.RemoteDocuments(ctx, bundle)
	})
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &FileConfigCandidate{
		source: s,
		config: loaded,
	}, nil
}

// prepare 业务作用：按启动时选定的来源方式重新取得本轮引导证据。
// 参数说明：
// - ctx：引导读取与声明校验的取消和期限。
// 返回：固定来源计划及严格 Nacos 模式的引导值，本步骤不进行远端读取。
func (s *FileConfigSource) prepare(ctx context.Context) (*naml.PreparedFileConfig, configboot.NacosBootstrap, error) {
	if s.nacos {
		return configboot.PrepareNacos(ctx, s.loader)
	}
	prepared, err := s.loader.Prepare(ctx)
	return prepared, configboot.NacosBootstrap{}, err
}

// finish 业务作用：装配本轮完整候选并确认导入没有改写应用启动约束。
// 参数说明：
// - ctx：配置读取、复验及最终权限比较的取消和期限。
// - prepared：已经通过实例来源合同校验的同证据引导计划。
// - remote：由本实例原生观察者预先确认的材料；nil 时使用原连接读取。
// 返回：可交给应用发布流程的完整配置，应用启动约束不一致则要求重启。
func (s *FileConfigSource) finish(ctx context.Context, prepared *naml.PreparedFileConfig, remote naml.RemoteImportSource) (*naml.FileConfig, error) {
	if !s.nacos {
		return prepared.Finish(ctx)
	}
	if remote == nil {
		remote = s.remote
	}
	loaded, err := prepared.FinishRemote(ctx, remote)
	if err != nil || s.application == nil {
		return loaded, err
	}
	value, present, err := loaded.Resolution().Lookup(ctx, "application")
	if err != nil {
		return nil, err
	}
	_, initialPresent := s.application["application"]
	allowed, err := sameConfigAuthority(ctx, s.application["application"], value)
	if err != nil {
		return nil, err
	}
	// 远端或本地导入的业务值可以换代，启动合同及字段存在性必须保留。
	if !allowed || initialPresent != present {
		return nil, ErrConfigSourceRestartRequired
	}
	return loaded, nil
}

// Revalidate 业务作用：在宿主准备资源后再次核对同一来源实例的完整候选，拒绝跨实例或已知过期材料。
// 参数说明：
// - ctx：实际来源复验及交付边界的取消和期限。
// - candidate：本实例成功交付的候选，不能由裸 FileConfig 或其它实例替代。
// 返回：已取得的本地证据仍有效时成功；不在应用发布锁内调用，远端已读版本由来源适配器管理。
func (s *FileConfigSource) Revalidate(ctx context.Context, candidate *FileConfigCandidate) (err error) {
	if s == nil {
		observeInvalidConfigSource()
		return ErrConfigSourceInvalid
	}
	completed := false
	defer func() {
		s.observeConfigSource(2, completed, err)
	}()
	// 实例身份是候选资格的一部分，相同 loader 也不能让另一启动合同的结果越过门禁。
	if ctx == nil || s.loader == nil || s.authority == nil || candidate == nil || candidate.source != s || candidate.config == nil {
		return ErrConfigSourceInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.loader.Revalidate(ctx, candidate.config); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	completed = true
	return nil
}

// Config 业务作用：向宿主提供完整候选值、来源身份和观察计划，供显式绑定及资源准备使用。
// 参数说明: 无。
// 返回：不可变 naml 候选；nil 或未初始化接收者返回 nil，不授予组件应用成功状态。
func (c *FileConfigCandidate) Config() *naml.FileConfig {
	if c == nil {
		return nil
	}
	return c.config
}
