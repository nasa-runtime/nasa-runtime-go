package napp

import (
	"context"
	"errors"
	"sync"

	"nasa/nalog"
	"nasa/naml"
)

var ErrConfigSourceInvalid = errors.New("napp: invalid configuration source or candidate")
var ErrConfigSourceRestartRequired = errors.New("napp: configuration source authority changed; restart required")

// FileConfigSource 冻结应用启动时的本地来源合同，不能由后续配置扩大导入或控制权限。
// 使用后不可复制；可并发读取候选，不创建后台任务、不接管借入根，也不发布业务配置。
type FileConfigSource struct {
	loader            *naml.FileConfigLoader
	imports           []naml.ImportEntry
	authority         map[string]any
	id                uint64
	faults            [3][8]nalog.EventGate
	observationMu     sync.Mutex
	observation       ConfigObservation
	observedDigest    [32]byte
	observationFaults [10]nalog.EventGate
}

// FileConfigCandidate 关联完整文件候选与授予来源资格的实例，不代表组件已经应用。
type FileConfigCandidate struct {
	source *FileConfigSource
	config *naml.FileConfig
}

// NewFileConfigSource 业务作用：在应用启动时冻结控制字段及有序导入，成功完成同次来源装配后交付初始候选。
// 参数说明：
// - ctx：引导读取、控制字段求值、完整装配及交付边界的取消和期限。
// - loader：宿主已固定根、环境、profile、权限及容量的加载器，借入根必须覆盖全部实际调用期间。
// 返回：冻结来源实例和完整初始候选；失败时两者均为空，不启动监听或应用资源。
func NewFileConfigSource(ctx context.Context, loader *naml.FileConfigLoader) (result *FileConfigSource, candidate *FileConfigCandidate, err error) {
	source := &FileConfigSource{
		loader: loader,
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
	prepared, err := loader.Prepare(ctx)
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
	loaded, err := prepared.Finish(ctx)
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
	if ctx == nil || s.loader == nil || s.authority == nil {
		return nil, ErrConfigSourceInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	prepared, err := s.loader.Prepare(ctx)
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
	loaded, err := prepared.Finish(ctx)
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

// Revalidate 业务作用：在宿主准备资源后再次核对同一来源实例的完整候选，拒绝跨实例或已知过期材料。
// 参数说明：
// - ctx：实际来源复验及交付边界的取消和期限。
// - candidate：本实例成功交付的候选，不能由裸 FileConfig 或其它实例替代。
// 返回：全部来源仍符合证据时成功；不在应用发布锁内调用，不保证复验之后文件不会再次变化。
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
