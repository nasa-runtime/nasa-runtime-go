package napp

import (
	"context"
	"errors"
	"sync"
	"time"

	"nasa/nalog"
	"nasa/naml"
)

// MaxReloadCandidateBytes 限制进入资源准备的候选确定JSON字节，来源读取与求值仍使用各自预算。
const MaxReloadCandidateBytes = 1 << 20

var ErrConfigReloadInvalid = errors.New("napp: invalid configuration reloader")
var ErrConfigReloadBusy = errors.New("napp: configuration reload still in progress")
var ErrConfigReloadStopped = errors.New("napp: configuration reload admission stopped")
var ErrConfigReloadCapacity = errors.New("napp: configuration reload retention capacity exceeded")
var ErrConfigReloadValidation = errors.New("napp: configuration candidate validation rejected")
var ErrConfigReloadRelease = errors.New("napp: prepared configuration resources remain unreleased")

// ConfigPreparedResource 持有一次目标准备取得的候选以及安装替换出的旧资源。
// Prepare正常返回后由FileConfigReloader接管其Release责任，不能在其它位置并发回收。
type ConfigPreparedResource interface {
	PreparedConfigApply
	// Release 业务作用：在发布门禁外排干并释放未安装候选或被替换资源，保留正在服务的新运行态。
	// 参数说明：
	// - ctx：整批共享的清理期限；忽略取消的实际调用仍须等待其真实返回。
	// 返回：nil证明该对象已无待回收责任；错误、panic或Goexit都保留同一对象供后续Drain重试，不得关闭当前已安装运行态。
	Release(ctx context.Context) error
}

// ConfigReloadTarget 冻结一个目标的完整配置依赖段和准备入口。
type ConfigReloadTarget struct {
	// Name 必须与初始ConfigView中的一个目标完全一致。
	Name string
	// Path 为唯一完整依赖段的naml严格路径，空串表示全树；准备不能暗中依赖其它段或可变环境。
	Path string
	// Prepare 在发布门禁外处理已复制节点，present区分缺失和null；不得改变当前运行态。
	// 非nil返回资源即移交回收责任，包括同时返回错误的情况；异常退出前未返回的资源须由准备器自行保留或回收。
	// nil入口表示该目标只允许保持已应用配置，变化记RestartRequired。
	Prepare func(ctx context.Context, value any, present bool) (ConfigPreparedResource, error)
}

// ConfigReloadOptions 固定候选的全局校验、有效快照保留额度与整批回收期限。
type ConfigReloadOptions struct {
	// Frozen 固定启动值或显式启用名称集合；变化拒绝整帧，规则在构造时复制，不隐式冻结任何组件路径。
	Frozen []ConfigFreezeRule
	// Validate 可选的全局候选结构门禁，构造及每次加载后调用；失败不准备目标或发布，不能改变当前运行态。
	Validate func(context.Context, *naml.Resolution) error
	// RetainedBytes 默认8MiB，累计不同有效/期望及启动冻结快照的确定JSON字节；不包含宿主旧视图及资源内存，不是RSS。
	RetainedBytes int
	// CleanupTimeout 默认5秒，整批共用一次期限；期限拒绝或回收失败保留对象并停止reload，实际成功优先。
	CleanupTimeout time.Duration
}

// ConfigReloadReport 区分来源观察、期望版本和本次目标应用事实。
type ConfigReloadReport struct {
	OwnerID uint64
	// ObservationRevision 为本次已接受的来源观察序号；未接受时为0，不等于业务版本。
	ObservationRevision uint64
	// Version 为本次报告对应的期望版本；Changed为false时仍可能含历史失败目标。
	Version uint64
	// Changed 只在实际发布新视图后为true；发布后的回收错误不清除它。
	Changed         bool
	Applied         int
	Failed          int
	RestartRequired int
}

// ConfigReloaderState 只描述当前owner的实际责任，不展开配置和目标名。
type ConfigReloaderState struct {
	OwnerID uint64
	// DriverID 非零时由唯一来源驱动借用重载准入，直接Reload拒绝为Busy。
	DriverID uint64
	// Version 为本owner已记入有效基线的版本；发布日志尚在进行时可能暂时落后于ConfigStore。
	Version           uint64
	InFlight          bool
	StopRequested     bool
	Closed            bool
	Failed            bool
	PendingResources  int
	RetainedSnapshots int
	RetainedBytes     int
}

// FileConfigReloader 串行准备固定来源的候选并跟踪各目标最后成功快照，不创建轮询任务。
// 使用后不可复制；借入来源根、应用与日志必须覆盖实际Reload及Drain责任。
type FileConfigReloader struct {
	mu      sync.Mutex
	id      uint64
	source  *FileConfigSource
	store   *ConfigStore
	gate    *Gate
	targets []ConfigReloadTarget
	options ConfigReloadOptions
	current *ConfigSnapshot
	// initial 仅在声明冻结规则时保留，并计入retained，不能让比较基线随成功更新漂移。
	initial   *ConfigSnapshot
	digest    [32]byte
	effective []*ConfigSnapshot
	retained  map[*ConfigSnapshot]int
	owners    []ConfigPreparedResource
	active    bool
	driver    uint64
	stopped   bool
	failed    bool
	done      chan struct{}
	cancel    context.CancelFunc
	faults    [16]nalog.EventGate
}

// NewFileConfigReloader 业务作用：把已应用初值、固定来源和目标准备器绑定为一个串行配置owner。
// 参数说明：
// - ctx：初始结构校验、路径读取及完整来源复验的取消和期限。
// - source：已冻结启动来源合同的实例，后续仅沿它加载，不接管os.Root关闭权。
// - initial：该来源的初始已应用候选，必须与store当前快照共享同一Resolution。
// - store：宿主已建立的视图槽；全部初始目标必须明确Applied，本owner存活期间须独占其发布职责。
// - gate：所属Application的真实共享准入，可以在应用开放前构造。
// - targets：恰好覆盖初始状态的有界目标集合，声明及准备函数在此固定。
// - options：全局校验、有效快照额度及共享回收期限，零值采用有限默认。
// 返回：未创建后台任务的owner；失败不准备资源。已绑定材料、初值超过1MiB、目标/版本/身份不一致或来源已变化时拒绝。
func NewFileConfigReloader(ctx context.Context, source *FileConfigSource, initial *FileConfigCandidate, store *ConfigStore, gate *Gate, targets []ConfigReloadTarget, options ConfigReloadOptions) (result *FileConfigReloader, err error) {
	defer func() {
		observeConfigReloadConstruction(result, err)
	}()
	if ctx == nil || source == nil || initial == nil || initial.source != source || initial.config == nil || store == nil || gate == nil || options.RetainedBytes < 0 || options.CleanupTimeout < 0 {
		return nil, ErrConfigReloadInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(targets) > MaxReloadTargets {
		return nil, ErrConfigReloadCapacity
	}
	current := store.Load()
	// 自动文件重载尚不持有材料准备与退役责任，不能接管已有材料绑定并在下一代遗漏它。
	if !validStoredView(current) || current.snapshot.secrets != nil || current.snapshot.resolution != initial.config.Resolution() || len(targets) != len(current.statuses) {
		return nil, ErrConfigReloadInvalid
	}
	if options.RetainedBytes == 0 {
		options.RetainedBytes = 8 << 20
	}
	if options.CleanupTimeout == 0 {
		options.CleanupTimeout = 5 * time.Second
	}
	size := initial.config.Fingerprint().Report().Bytes
	if size > MaxReloadCandidateBytes || size > options.RetainedBytes {
		return nil, ErrConfigReloadCapacity
	}
	frozen := make([]ConfigReloadTarget, len(targets))
	seen := make(map[string]struct{}, len(targets))
	for index, target := range targets {
		status, exists := current.statuses[target.Name]
		if !exists || !validResourceName(target.Name) || status.State != ReloadApplied || status.AppliedVersion != current.snapshot.version {
			return nil, ErrConfigReloadInvalid
		}
		if _, duplicate := seen[target.Name]; duplicate {
			return nil, ErrConfigReloadInvalid
		}
		seen[target.Name] = struct{}{}
		if _, _, err := current.snapshot.Lookup(ctx, target.Path); err != nil {
			return nil, err
		}
		frozen[index] = target
	}
	options.Frozen, err = freezeConfigRules(ctx, current.snapshot, options.Frozen)
	if err != nil {
		return nil, err
	}
	if options.Validate != nil {
		if err := options.Validate(ctx, current.snapshot.resolution); err != nil {
			if cause := ctx.Err(); cause != nil {
				return nil, cause
			}
			return nil, ErrConfigReloadValidation
		}
	}
	// 初始化也要复验完整来源，不能以曾经成功读取的候选绑定已经变化的运行基线。
	if err := source.Revalidate(ctx, initial); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if store.Load() != current {
		return nil, ErrConfigVersionStale
	}
	if store.Snapshot().Closed {
		return nil, ErrConfigStoreClosed
	}
	effective := make([]*ConfigSnapshot, len(targets))
	for index := range effective {
		effective[index] = current.snapshot
	}
	var pinned *ConfigSnapshot
	if len(options.Frozen) != 0 {
		pinned = current.snapshot
	}
	return &FileConfigReloader{
		id:        applicationSequence.Add(1),
		source:    source,
		store:     store,
		gate:      gate,
		targets:   frozen,
		options:   options,
		current:   current.snapshot,
		digest:    initial.config.Fingerprint().Digest(),
		effective: effective,
		retained:  map[*ConfigSnapshot]int{current.snapshot: size},
		initial:   pinned,
	}, nil
}

// Snapshot 业务作用：观察本owner已记入有效基线的版本与仍持有的真实准备、回收责任。
// 参数说明: 无。
// 返回：独立有限状态；Closed只在已停止、调用真实结束且没有待回收对象时成立，不证明宿主业务资源已关闭。
func (r *FileConfigReloader) Snapshot() ConfigReloaderState {
	if r == nil || r.id == 0 {
		return ConfigReloaderState{}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	pending := 0
	for _, owner := range r.owners {
		if owner != nil {
			pending++
		}
	}
	size := 0
	for _, bytes := range r.retained {
		size += bytes
	}
	return ConfigReloaderState{
		OwnerID:           r.id,
		DriverID:          r.driver,
		Version:           r.current.Version(),
		InFlight:          r.active,
		StopRequested:     r.stopped,
		Closed:            r.stopped && !r.active && pending == 0,
		Failed:            r.failed,
		PendingResources:  pending,
		RetainedSnapshots: len(r.retained),
		RetainedBytes:     size,
	}
}

// StopAdmission 业务作用：永久关闭新候选准入并请求当前调用在安装边界之前停止。
// 参数说明: 无。
// 返回：无I/O、不等待实际调用或释放资源；已开始的同步安装仍完成同次发布，后续由Drain确认真实回收。
func (r *FileConfigReloader) StopAdmission() {
	if r == nil || r.id == 0 {
		return
	}
	r.mu.Lock()
	r.stopped = true
	cancel := r.cancel
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// beginConfigReload 业务作用：为直接候选或回收调用预留唯一名额，不排队积累工作。
// 参数说明：
// - cleanup：仅回收时允许已停止实例，不能据此加载或安装新配置。
// 返回：取得名额时成功；并发工作、已停止或无效实例明确拒绝，名额须保留到终态日志实际返回。
func (r *FileConfigReloader) beginConfigReload(cleanup bool) error {
	return r.beginOwnedConfigReload(cleanup, 0)
}

// beginOwnedConfigReload 业务作用：复核唯一驱动的借用资格并为实际调用预留名额。
// 参数说明：
// - cleanup：只允许回收已取得资源，不能借此绕过候选准入。
// - driver：直接调用为0，来源驱动须使用当前登记身份。
// 返回：取得名额时成功；停止、并发或身份不符时拒绝，资源回收不受驱动借用限制。
func (r *FileConfigReloader) beginOwnedConfigReload(cleanup bool, driver uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.id == 0 || r.current == nil {
		return ErrConfigReloadInvalid
	}
	if !cleanup && r.stopped {
		return ErrConfigReloadStopped
	}
	// 驱动持有整个来源循环的准入，空闲期间也不允许另一调用切换它的观察基线。
	if r.active || (!cleanup && r.driver != driver) {
		return ErrConfigReloadBusy
	}
	r.active = true
	r.done = make(chan struct{})
	return nil
}

// endConfigReload 业务作用：在所有实际调用和终态日志结束后释放唯一名额并唤醒排干观察者。
// 参数说明: 无。
// 返回：无I/O；不丢弃仍待回收对象，也不重新开放已停止实例。
func (r *FileConfigReloader) endConfigReload() {
	r.mu.Lock()
	r.active = false
	r.cancel = nil
	close(r.done)
	r.mu.Unlock()
}

// stopConfigReloadFailure 业务作用：在异常控制流或回收失败后先关闭重载准入，防止继续积累候选资源。
// 参数说明: 无。
// 返回：无I/O；保留所有已取得对象，由后续Drain继续实际关闭。
func (r *FileConfigReloader) stopConfigReloadFailure() {
	r.mu.Lock()
	r.stopped = true
	r.failed = true
	cancel := r.cancel
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}
