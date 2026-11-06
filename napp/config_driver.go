package napp

import (
	"context"
	"errors"
	"sync"
	"time"

	"nasa/nalog"
	"nasa/naml"
)

// ErrConfigDriverExited 表示来源驱动已失去继续运行资格，真实责任仍须通过Wait确认。
var ErrConfigDriverExited = errors.New("napp: configuration driver exited")

// ConfigDriverOptions 固定文件观察、候选处理和补读的预算，不从被观察配置取得。
type ConfigDriverOptions struct {
	// Watcher 使用naml的有界轮询配置；不启用原生操作系统通知。
	Watcher naml.FileWatcherOptions
	// RetryInterval 默认1秒，至少10毫秒。每次候选处理前固定等待，不随新事件延长，也不积累周期任务。
	RetryInterval time.Duration
	// ReloadTimeout 默认30秒，覆盖加载、准备、发布前检查与基线复验；不截断真实I/O，资源回收仍沿reloader固定预算。
	ReloadTimeout time.Duration
}

// ConfigDriverState 描述驱动责任及最近一次正常返回的重扫结果，不代替Store中的业务视图。
type ConfigDriverState struct {
	OwnerID       uint64
	Attempts      uint64
	Acknowledged  uint64
	InFlight      bool
	StopRequested bool
	Closed        bool
	Failed        bool
	// LastAttemptOK 只证明候选处理与观察基线复验成功；目标失败和重启要求仍在LastReload中。
	LastAttemptOK bool
	Reason        string
	LastReload    ConfigReloadReport
}

// FileConfigDriver 独占借用一个reloader，拥有一个文件观察器和一个串行重扫循环；使用后不可复制。
// Shutdown只排干本驱动及其观察器，宿主仍须Drain借入reloader并关闭业务资源、Store和来源根。
type FileConfigDriver struct {
	mu       sync.Mutex
	reloader *FileConfigReloader
	watcher  *naml.FileWatcher
	options  ConfigDriverOptions
	ctx      context.Context
	cancel   context.CancelFunc
	done     chan struct{}
	state    ConfigDriverState
	faults   [2][17]nalog.EventGate
}

// StartFileConfigDriver 业务作用：绑定当前来源基线和唯一重载借用权，建立可排干的自动重扫责任。
// 参数说明：
// - ctx：初始化与驱动生命周期，取消请求停止但不证明读取或回收已结束。
// - reloader：已绑定真实应用门禁的owner；驱动存活期间直接Reload和第二个驱动均拒绝为Busy。
// - baseline：来自同一来源且最终值等于当前期望配置的完整候选，启动时再次完整复验。
// - options：固定轮询、重扫间隔和协作期限，零值采用有限默认。
// 返回：启动两个串行循环且不取得借入资源关闭权；应用尚未开放时只观察，激活后才处理初始补读。
func StartFileConfigDriver(ctx context.Context, reloader *FileConfigReloader, baseline *FileConfigCandidate, options ConfigDriverOptions) (result *FileConfigDriver, err error) {
	if ctx == nil || reloader == nil || baseline == nil || baseline.config == nil || options.RetryInterval < 0 || options.ReloadTimeout < 0 {
		observeConfigDriverConstruction(ErrConfigReloadInvalid)
		return nil, ErrConfigReloadInvalid
	}
	if options.RetryInterval == 0 {
		options.RetryInterval = time.Second
	}
	if options.ReloadTimeout == 0 {
		options.ReloadTimeout = 30 * time.Second
	}
	if options.RetryInterval < 10*time.Millisecond {
		observeConfigDriverConstruction(ErrConfigReloadInvalid)
		return nil, ErrConfigReloadInvalid
	}
	if err := ctx.Err(); err != nil {
		observeConfigDriverConstruction(err)
		return nil, err
	}
	id := applicationSequence.Add(1)
	if err := reloader.claimConfigDriver(id, baseline); err != nil {
		observeConfigDriverConstruction(err)
		return nil, err
	}
	d := &FileConfigDriver{
		reloader: reloader,
		options:  options,
		done:     make(chan struct{}),
		state:    ConfigDriverState{OwnerID: id},
	}
	started := false
	defer func() {
		if !started {
			// 初始化未交付也不能遗留已启动的观察器；真实结束之后才归还独占借用权。
			defer d.releaseConfigDriver()
			if d.cancel != nil {
				d.cancel()
			}
			if d.watcher != nil {
				_ = d.watcher.Shutdown(context.Background())
			}
			failure := err
			if failure == nil {
				failure = ErrConfigDriverExited
			}
			observeConfigDriverConstruction(failure)
		}
	}()
	// 已知应用或视图已经关闭时不再建立来源观察责任，后续安装仍由共享门禁再次复核。
	reloader.gate.mu.RLock()
	closed := reloader.gate.closed
	reloader.gate.mu.RUnlock()
	if closed {
		return nil, ErrClosed
	}
	if reloader.store.Snapshot().Closed {
		return nil, ErrConfigStoreClosed
	}
	owner, cancel := context.WithCancel(ctx)
	d.ctx, d.cancel = owner, cancel
	d.watcher, err = naml.StartFileWatcher(owner, reloader.source.loader, baseline.config, options.Watcher)
	if err != nil {
		return nil, err
	}
	if err = owner.Err(); err != nil {
		return nil, err
	}
	if reloader.Snapshot().StopRequested {
		return nil, ErrConfigReloadStopped
	}
	observeConfigDriverConstruction(nil)
	go d.runConfigDriver()
	started = true
	return d, nil
}

// claimConfigDriver 业务作用：在创建观察任务之前取得唯一驱动借用权，防止多个来源循环相互覆盖基线。
// 参数说明：
// - id：新驱动的本地身份。
// - baseline：同一来源交付的完整候选，不允许用其它来源或旧期望值建立观察基线。
// 返回：无I/O；已停止、正在执行、已有驱动或身份不符时不登记借用。
func (r *FileConfigReloader) claimConfigDriver(id uint64, baseline *FileConfigCandidate) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.id == 0 || r.current == nil || baseline.source != r.source {
		return ErrConfigReloadInvalid
	}
	if r.stopped {
		return ErrConfigReloadStopped
	}
	if r.active || r.driver != 0 {
		return ErrConfigReloadBusy
	}
	if r.store.Load().Snapshot() != r.current || baseline.config.Fingerprint().Digest() != r.digest {
		return ErrConfigVersionStale
	}
	r.driver = id
	return nil
}

// releaseConfigDriver 业务作用：在本驱动和观察器的真实责任结束后归还对应借用权，不影响后来实例。
// 参数说明: 无。
// 返回：无I/O，不清除reloader的永久停止状态或待回收对象。
func (d *FileConfigDriver) releaseConfigDriver() {
	d.reloader.mu.Lock()
	if d.reloader.driver == d.state.OwnerID {
		d.reloader.driver = 0
	}
	d.reloader.mu.Unlock()
}
