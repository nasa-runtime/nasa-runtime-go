package naml

import (
	"context"
	"log/slog"
	"os"
	"path"

	"nasa/nalog"
)

// FileConfigOptions 固定本地配置引导、环境和求值策略，不能从配置正文提高权限。
type FileConfigOptions struct {
	// Source 包含必需主文件、单个 profile 选择及每轮文件读取/解析预算。
	Source ProfileLoadOptions
	// ImportPolicy 零值禁止非空导入，启用远端描述时还需宿主提供实际读取来源。
	ImportPolicy ImportPolicy
	// RemoteImports 借用宿主的外部配置读取能力，nil 时拒绝远端导入。
	RemoteImports RemoteImportSource
	// Imports 限制引导声明和文件模式规模，不由正文提供额度。
	Imports ImportOptions
	// DirectoryReadCalls 限制每个通配组的一轮枚举，零值采用默认。
	DirectoryReadCalls int
	// Overlay 默认使用 APP__ 字符串覆盖，结构化 JSON 必须显式开启。
	Overlay OverlayOptions
	// DisableOverlay 只关闭结构覆盖，表达式环境回退仍由 Resolve 决定。
	DisableOverlay bool
	// Resolve 固定表达式、环境回退、字段提示和每次树求值限额。
	Resolve Options
	// Fingerprint 约束最终值编码，超额不交付完整候选。
	Fingerprint FingerprintOptions
	// Observation 约束文件及远端导入观察的身份编码，不包含环境或应用状态。
	Observation ObservationOptions
	// WatchPlan 约束交付给宿主的文件与目录观察需求，不启动监听。
	WatchPlan WatchPlanOptions
}

// FileConfigLoader 固定环境、主文件、profile 和宿主权限，分阶段构造启动候选，不发布运行态。
// 每次 Prepare 是新的引导观察；使用后不可复制，可并发创建独立候选，不自动执行热更新。
type FileConfigLoader struct {
	profile       *ProfileLoader
	planner       *ImportPlanner
	overlay       *Overlay
	resolver      *Resolver
	fingerprinter *Fingerprinter
	observer      *SourceFingerprinter
	watchPlanner  *WatchPlanner
	options       FileImportOptions
	remote        RemoteImportSource
	id            uint64
	faults        [3][len(configErrorKinds) + 3]nalog.EventGate
}

// PreparedFileConfig 将私有引导树、导入计划与同次主文件/profile证据绑定，后续内容变化不会重选计划。
type PreparedFileConfig struct {
	loader    *FileConfigLoader
	base      *FileBatch
	bootstrap *OverlaidDocument
	imports   *ImportPlan
	files     *FileImportLoader
	resolver  *Resolver
}

// FileConfig 是已完成来源装配、环境覆盖、求值和本地证据复验的候选，不代表组件已应用。
type FileConfig struct {
	owner       uint64
	loader      *FileImportLoader
	files       *ImportedFiles
	resolution  *Resolution
	fingerprint *ValueFingerprint
	observation *SourceFingerprint
	watch       *WatchPlan
	environment map[string]string
}

var bootstrapConfigFault nalog.EventGate

// NewFileConfigLoader 业务作用：在任何读取前固定本地引导来源、环境快照和解析权限。
// 参数说明：
// - root：宿主已打开的受信根，全部准备、完成和复验结束后由宿主关闭。
// - environment：固定环境快照；nil 为空，不捕获或再次查询进程环境。
// - options：主文件/profile、导入、覆盖、求值及容量策略，构造后不受调用方修改影响。
// 返回：可分阶段构造独立启动候选的加载器；任何配置非法拒绝，不创建文件、连接或后台任务。
func NewFileConfigLoader(root *os.Root, environment *Environment, options FileConfigOptions) (result *FileConfigLoader, err error) {
	defer func() {
		if err != nil {
			if decision := bootstrapConfigFault.Failure(); decision.Emit {
				_, reason, level := classifyFailure(err)
				configLogger.Log(context.Background(), level, "configuration bootstrap rejected", "operation", "file_config_options", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
	}()
	if options.DirectoryReadCalls < 0 {
		return nil, &ConfigError{kind: Invalid}
	}
	profile, err := NewProfileLoader(root, environment, options.Source)
	if err != nil {
		return nil, err
	}
	planner, err := NewImportPlanner(path.Dir(options.Source.Base.Path), options.ImportPolicy, options.Imports)
	if err != nil {
		return nil, err
	}
	resolver, err := NewResolver(environment, options.Resolve)
	if err != nil {
		return nil, err
	}
	fingerprinter, err := NewFingerprinter(options.Fingerprint)
	if err != nil {
		return nil, err
	}
	observer, err := NewSourceFingerprinter(options.Observation)
	if err != nil {
		return nil, err
	}
	watchPlanner, err := NewWatchPlanner(options.WatchPlan)
	if err != nil {
		return nil, err
	}
	// 即使当前关闭覆盖，也校验其受信配置；关闭时使用空环境，不读取任何环境覆盖材料。
	overlayEnvironment := environment
	if options.DisableOverlay {
		overlayEnvironment = nil
	}
	overlay, err := NewOverlay(overlayEnvironment, options.Overlay)
	if err != nil {
		return nil, err
	}
	result = &FileConfigLoader{
		profile:       profile,
		planner:       planner,
		overlay:       overlay,
		resolver:      resolver,
		fingerprinter: fingerprinter,
		observer:      observer,
		watchPlanner:  watchPlanner,
		options: FileImportOptions{
			Load:               options.Source.Load,
			DirectoryReadCalls: options.DirectoryReadCalls,
		},
		remote: options.RemoteImports,
		id:     configSequence.Add(1),
	}
	if decision := bootstrapConfigFault.Recovery(); decision.Emit {
		configLogger.Info("configuration bootstrap options observed valid", "operation", "file_config_options", "owner_id", result.id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	configLogger.Info("configuration bootstrap prepared", "operation", "file_config_ready", "owner_id", result.id)
	return result, nil
}

// Prepare 业务作用：读取主文件与唯一活动 profile，只求值引导控制段并冻结与该轮证据一致的导入计划。
// 参数说明：
// - ctx：来源读取、环境覆盖、选择性求值及交付前复验的取消和期限。
// 返回：可显式选择引导字段的私有准备结果；不读取导入文件，不执行完整业务求值或应用配置。
func (l *FileConfigLoader) Prepare(ctx context.Context) (result *PreparedFileConfig, err error) {
	return l.prepare(ctx, false)
}

// PrepareRemote 业务作用：保留尚待宿主绑定读取能力的远端声明，以便宿主先裁决引导开关及连接参数。
// 参数说明：
// - ctx：引导来源读取、选择性求值、计划冻结及本地复验的取消和期限。
// 返回：同次来源证据绑定的计划，仍按构造时的 ImportPolicy 拒绝未授权声明，不发出远端请求。
func (l *FileConfigLoader) PrepareRemote(ctx context.Context) (*PreparedFileConfig, error) {
	return l.prepare(ctx, true)
}

// prepare 业务作用：共享本地证据准备及导入声明冻结，保持普通入口与分阶段远端入口使用一致的权限。
// 参数说明：
// - ctx：引导读取及本地复验的取消和期限。
// - pendingRemote：允许计划保留尚未绑定读取能力的远端声明，由宿主显式选择。
// 返回：已复验的引导证据和导入计划；普通入口没有适配器时拒绝任何远端声明。
func (l *FileConfigLoader) prepare(ctx context.Context, pendingRemote bool) (result *PreparedFileConfig, err error) {
	if l == nil || l.profile == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	defer func() {
		l.observeFileConfig(0, result != nil, err)
	}()
	base, err := l.profile.Load(ctx)
	if err != nil {
		return nil, err
	}
	bootstrap, err := l.overlay.Apply(ctx, base.document.tree)
	if err != nil {
		return nil, err
	}
	tree := map[string]any{}
	if value, exists := bootstrap.tree["yml"]; exists {
		if yml, ok := value.(map[string]any); ok {
			if declarations, ok := yml["imports"].([]any); ok && len(declarations) > l.planner.options.Declarations {
				return nil, &ConfigError{kind: Limit}
			}
		}
		selected, err := l.resolver.ResolveSelectedOverlaid(ctx, bootstrap, []string{"yml"})
		if err != nil {
			return nil, err
		}
		tree["yml"] = selected.values["yml"]
	}
	imports, err := l.planner.Parse(ctx, tree)
	if err != nil {
		return nil, err
	}
	files, err := newFileImportLoader(l.profile.batch.files.root, l.profile.batch.plan, imports, l.options, pendingRemote || l.remote != nil)
	if err != nil {
		return nil, err
	}
	// 选择性求值和日志可能耗时，交付引导材料前必须确认实际来源没有已知变化。
	if err := l.profile.Revalidate(ctx, base); err != nil {
		return nil, err
	}
	return &PreparedFileConfig{
		loader:    l,
		base:      base,
		bootstrap: bootstrap,
		imports:   imports,
		files:     files,
	}, nil
}

// Select 业务作用：在冻结的引导树上只求值宿主需要的字段及其依赖，不提前执行其它业务表达式。
// 参数说明：
// - ctx：本次选择性求值的取消和期限。
// - paths：显式选择的配置路径，空路径表示根。
// 返回：独立选择结果，保留环境字面量与本准备句柄追加的保护；不重新读取文件，实际来源资格仍由 Finish 复验。
func (p *PreparedFileConfig) Select(ctx context.Context, paths []string) (*Selection, error) {
	if p == nil || p.loader == nil || p.bootstrap == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	return p.preparedResolver().ResolveSelectedOverlaid(ctx, p.bootstrap, paths)
}

// SelectPresent 业务作用：在引导阶段只取得已经声明的可选控制字段，保留缺失与显式 null 的区别。
// 参数说明：
// - ctx：整树门禁、路径校验及实际选择求值的取消和期限。
// - paths：有限的可选请求路径，空路径仍表示整个根；所有路径必须合法，即使该字段不存在。
// 返回：按本句柄保护策略交付实际存在的请求；未保护字段的表达式、类型、权限或依赖失败仍拒绝，不读取导入来源。
func (p *PreparedFileConfig) SelectPresent(ctx context.Context, paths []string) (*Selection, error) {
	if p == nil || p.loader == nil || p.bootstrap == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	return p.preparedResolver().selectValues(ctx, p.bootstrap.tree, paths, p.bootstrap.origins, true)
}

// Finish 业务作用：只按同次引导证据的冻结计划完成来源装配、最终环境覆盖及完整求值。
// 参数说明：
// - ctx：引导资格、来源获取、求值和最终复验边界的取消和期限。
// 返回：按本句柄保护策略交付完整候选；主文件或任一 profile 候选已知变化均拒绝，不重新解释 imports 或以新引导替换旧材料。
func (p *PreparedFileConfig) Finish(ctx context.Context) (*FileConfig, error) {
	if p == nil || p.loader == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	return p.FinishRemote(ctx, p.loader.remote)
}

// FinishRemote 业务作用：用宿主在引导裁决后选定的读取能力完成固定计划，共用本地资格门禁。
// 参数说明：
// - ctx：来源获取、候选装配与复验的取消和期限。
// - source：适配该冻结计划的读取能力；没有远端声明时不调用，存在远端声明时不得为 nil。
// 返回：完整候选；权限、证据或任一来源失败时不交付部分材料。
func (p *PreparedFileConfig) FinishRemote(ctx context.Context, source RemoteImportSource) (result *FileConfig, err error) {
	if p == nil || p.loader == nil || p.files == nil || p.base == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	l := p.loader
	defer func() {
		l.observeFileConfig(1, result != nil, err)
	}()
	// 已知引导失效时先拒绝，不能继续访问按旧声明选出的导入来源。
	if err := l.profile.Revalidate(ctx, p.base); err != nil {
		return nil, err
	}
	var remote []RemoteImportDocument
	if p.files.remoteCount > 0 {
		// 远端声明只冻结身份，缺少宿主读取能力时不能以空返回跳过可选或必需来源。
		if source == nil {
			return nil, &ConfigError{kind: Unsupported}
		}
		// 先确认原引导资格再调用宿主读取，远端材料取得后仍用完全相同的本地计划复验。
		received, err := source(ctx, p.imports)
		if err != nil {
			return nil, err
		}
		remote = received
	}
	files, err := p.files.load(ctx, remote)
	if err != nil {
		return nil, err
	}
	// 入口复验与实际重读之间仍可能变化，必须比较本次候选中的引导证据，防止旧计划搭配新正文。
	if err := p.matchBootstrap(ctx, files); err != nil {
		return nil, err
	}
	overlaid, err := l.overlay.Apply(ctx, files.files.document.tree)
	if err != nil {
		return nil, err
	}
	resolution, err := p.preparedResolver().ResolveOverlaid(ctx, overlaid)
	if err != nil {
		return nil, err
	}
	fingerprint, err := l.fingerprinter.Sum(ctx, resolution)
	if err != nil {
		return nil, err
	}
	observation, err := l.observer.Sum(ctx, files)
	if err != nil {
		return nil, err
	}
	watch, err := l.watchPlanner.Build(ctx, files)
	if err != nil {
		return nil, err
	}
	// 完整表达式求值之后仍须复核文件和目录集合，来源资格不能由内存求值成功替代。
	if err := p.files.Revalidate(ctx, files); err != nil {
		return nil, err
	}
	return &FileConfig{
		owner:       l.id,
		loader:      p.files,
		files:       files,
		resolution:  resolution,
		fingerprint: fingerprint,
		observation: observation,
		watch:       watch,
		environment: overlaid.origins,
	}, nil
}

// matchBootstrap 业务作用：将本次实际重读的基线与冻结引导材料逐槽对应，拒绝相同值下的来源替换。
// 参数说明：
// - ctx：逐项证据裁决的取消和期限。
// - files：本次完整装配并复验的来源。
// 返回：每项缺失状态、身份、模式、长度、修改时刻和原文摘要均一致时成功，不把内容等价视为身份等价。
func (p *PreparedFileConfig) matchBootstrap(ctx context.Context, files *ImportedFiles) error {
	if len(files.files.observations) < len(p.base.observations) {
		return &ConfigError{kind: SourceChanged}
	}
	for index, previous := range p.base.observations {
		if err := ctx.Err(); err != nil {
			return err
		}
		next := files.files.observations[index]
		if previous == nil && next == nil {
			continue
		}
		if previous == nil || next == nil || previous.path != next.path || !sameFileObservation(previous.info, next.info) || previous.digest != next.digest {
			return &ConfigError{kind: SourceChanged}
		}
	}
	return nil
}

// Load 业务作用：连续执行新的引导观察与完整装配，方便不需要分阶段引导字段的宿主。
// 参数说明：
// - ctx：本次准备、完成和证据复验共享的取消与期限。
// 返回：完整配置候选；每次调用独立准备，不代表对已运行应用的热更新授权。
func (l *FileConfigLoader) Load(ctx context.Context) (*FileConfig, error) {
	prepared, err := l.Prepare(ctx)
	if err != nil {
		return nil, err
	}
	return prepared.Finish(ctx)
}

// Revalidate 业务作用：在宿主业务校验结束后再次核对候选的本地证据，远端读取得到的版本由宿主管理。
// 参数说明：
// - ctx：本轮来源复验的取消和期限。
// - candidate：本加载器完整交付的候选，不接受其它 owner 或未初始化结果。
// 返回：所有文件、精确缺失与目录集合观察一致时成功；不保证后续文件系统不变。
func (l *FileConfigLoader) Revalidate(ctx context.Context, candidate *FileConfig) (err error) {
	if l == nil || l.profile == nil {
		return &ConfigError{kind: Invalid}
	}
	complete := false
	defer func() {
		l.observeFileConfig(2, complete, err)
	}()
	if candidate == nil || candidate.owner != l.id || candidate.loader == nil || candidate.files == nil || candidate.resolution == nil {
		return &ConfigError{kind: Invalid}
	}
	err = candidate.loader.Revalidate(ctx, candidate.files)
	complete = err == nil
	return err
}

// observeFileConfig 业务作用：把引导准备、完整求值交付和宿主后续复验分别记录为有限终态。
// 参数说明：
// - phase：0为准备、1为完成、2为显式复验。
// - complete：当前阶段实际成功完成。
// - err：正常返回的错误；未完成且无错误表示异常退出。
// 返回：脱敏完成、拒绝和恢复事件，终态日志结束前当前调用仍承担责任。
func (l *FileConfigLoader) observeFileConfig(phase int, complete bool, err error) {
	operation := [...]string{"file_config_prepare", "file_config_finish", "file_config_revalidate"}[phase]
	if !complete {
		index, reason, level := len(configErrorKinds)+2, "abnormal_exit", slog.LevelError
		if err != nil {
			index, reason, level = classifyFailure(err)
		}
		if decision := l.faults[phase][index].Failure(); decision.Emit {
			configLogger.Log(context.Background(), level, "configuration candidate rejected", "operation", operation+"_reject", "owner_id", l.id, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range l.faults[phase] {
		if decision := l.faults[phase][index].Recovery(); decision.Emit {
			configLogger.Info("configuration candidate observed valid", "operation", operation+"_recovered", "owner_id", l.id, "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	configLogger.Info("configuration candidate completed", "operation", operation+"_complete", "owner_id", l.id)
}
