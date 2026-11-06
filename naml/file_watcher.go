package naml

import (
	"context"
	"errors"
	"sync"
	"time"

	"nasa/nalog"
)

var (
	// ErrFileWatcherStopped 表示观察器已停止接受基线切换，不等于真实读取已退出。
	ErrFileWatcherStopped = errors.New("naml: file watcher stopped")
	// ErrFileWatcherExited 表示真实排干已完成但观察循环曾异常退出，宿主不能继续依赖该实例监测来源。
	ErrFileWatcherExited = errors.New("naml: file watcher exited")
)

// FileWatcherOptions 固定完整来源复验的间隔和协作期限，不从配置正文取得。
type FileWatcherOptions struct {
	// Interval 默认1秒，至少10毫秒；上一轮真实完成后才开始等待。
	Interval time.Duration
	// CheckTimeout 默认5秒，约束周期复验可取消边界，不能截断尚未返回的系统读取或同步日志。
	CheckTimeout time.Duration
}

// FileWatcherReport 描述观察器本地责任，LastCheckOK 只代表当前基线最近一次完成的复验。
type FileWatcherReport struct {
	OwnerID          uint64
	Revision         uint64
	Checks           uint64
	Discarded        uint64
	StopRequested    bool
	Closed           bool
	InFlight         bool
	ReconcilePending bool
	LastCheckOK      bool
	Reason           string
	Failed           bool
}

// FileWatcher 借用固定加载器轮询完整来源，不自动加载新配置或发布运行态；使用后不可复制。
type FileWatcher struct {
	mu            sync.Mutex
	loader        *FileConfigLoader
	current       *FileConfig
	options       FileWatcherOptions
	ctx           context.Context
	cancel        context.CancelFunc
	inbox         *WatchInbox
	done          chan struct{}
	reconcileDone chan struct{}
	state         FileWatcherReport
	faults        [3][len(configErrorKinds) + 3]nalog.EventGate
}

var fileWatcherConfigFault nalog.EventGate

// StartFileWatcher 业务作用：从同一加载器的完整候选建立唯一轮询责任，任何读取仍受原根能力和来源预算约束。
// 参数说明：
// - ctx：初始化复验和观察器生命周期；取消请求停止，但宿主仍须 Wait 真实完成。
// - loader：固定加载器，根句柄由宿主在观察器和其它借用者全部结束后关闭。
// - candidate：该加载器交付且经宿主授权采用的观察基线，不代表业务资源已应用。
// - options：轮询间隔和每轮协作期限，零值采用默认，负值及过短间隔拒绝。
// 返回：完整初始化后启动一个观察循环；失败不留下后台任务，不取得根关闭权或运行态发布权。
func StartFileWatcher(ctx context.Context, loader *FileConfigLoader, candidate *FileConfig, options FileWatcherOptions) (result *FileWatcher, err error) {
	defer func() {
		if err != nil {
			if decision := fileWatcherConfigFault.Failure(); decision.Emit {
				_, reason, level := classifyFailure(err)
				configLogger.Log(context.Background(), level, "configuration file watcher rejected", "operation", "file_watcher_config", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
	}()
	if ctx == nil || loader == nil || loader.id == 0 || candidate == nil || candidate.owner != loader.id || options.Interval < 0 || options.CheckTimeout < 0 {
		return nil, &ConfigError{kind: Invalid}
	}
	if options.Interval == 0 {
		options.Interval = time.Second
	}
	if options.CheckTimeout == 0 {
		options.CheckTimeout = 5 * time.Second
	}
	if options.Interval < 10*time.Millisecond {
		return nil, &ConfigError{kind: Invalid}
	}
	// 只有完整来源资格成立才建立后台责任，不能把未复验的候选当成监测基线。
	if err := loader.Revalidate(ctx, candidate); err != nil {
		return nil, err
	}
	ownerContext, cancel := context.WithCancel(ctx)
	started := false
	defer func() {
		if !started {
			cancel()
		}
	}()
	w := &FileWatcher{
		loader:  loader,
		current: candidate,
		options: options,
		ctx:     ownerContext,
		cancel:  cancel,
		inbox:   NewWatchInbox(),
		done:    make(chan struct{}),
		state: FileWatcherReport{
			OwnerID:     configSequence.Add(1),
			Revision:    1,
			LastCheckOK: true,
		},
	}
	// 初始化复验与循环开始之间仍有变化窗口，先保留一次补读需求，由宿主按票据完整处理。
	if err := w.inbox.Notify(WatchRescan); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if decision := fileWatcherConfigFault.Recovery(); decision.Emit {
		configLogger.Info("configuration file watcher options observed valid", "operation", "file_watcher_config", "owner_id", w.state.OwnerID, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	go w.run()
	started = true
	return w, nil
}

// run 业务作用：串行承担周期复验，不因超时或慢输出启动替代扫描，退出时继续等待已受理基线切换。
// 参数说明: 无。
// 返回：正常停止或异常退出均由终态流程保留真实责任，不自动重启观察循环。
func (w *FileWatcher) run() {
	normal := false
	defer func() {
		_ = recover()
		w.finish(normal)
	}()
	configLogger.Info("configuration file watcher started", "operation", "file_watcher_start", "owner_id", w.state.OwnerID, "state_sequence", 1)
	for {
		if w.ctx.Err() != nil {
			normal = true
			return
		}
		ctx, cancel := context.WithTimeout(w.ctx, w.options.CheckTimeout)
		func() {
			defer cancel()
			w.check(ctx)
		}()
		timer := time.NewTimer(w.options.Interval)
		select {
		case <-w.ctx.Done():
			timer.Stop()
			normal = true
			return
		case <-timer.C:
		}
	}
}

// check 业务作用：完整复验一份固定基线，只让仍属于当前轮次的结果更新观察状态。
// 参数说明：
// - ctx：本轮可取消读取边界的期限，不替代真实系统调用完成。
// 返回：变化或取得失败保留重扫信号；旧基线的迟到结果丢弃，任何日志返回前本轮仍占用扫描责任。
func (w *FileWatcher) check(ctx context.Context) {
	w.mu.Lock()
	if w.state.StopRequested {
		w.mu.Unlock()
		return
	}
	candidate := w.current
	w.state.InFlight = true
	w.mu.Unlock()
	defer func() {
		w.mu.Lock()
		w.state.InFlight = false
		w.mu.Unlock()
	}()
	err := w.loader.Revalidate(ctx, candidate)
	w.mu.Lock()
	w.state.Checks = incrementWatchCount(w.state.Checks)
	// 新基线已发布或已请求停止时，旧扫描不能覆盖当前健康事实，也不取得新的观察动作资格。
	if candidate != w.current || w.state.StopRequested || w.ctx.Err() != nil {
		w.state.Discarded = incrementWatchCount(w.state.Discarded)
		w.mu.Unlock()
		return
	}
	w.state.LastCheckOK = err == nil
	w.state.Reason = ""
	if err != nil {
		_, w.state.Reason, _ = classifyFailure(err)
	}
	w.mu.Unlock()
	if err != nil {
		reason := WatchBackendError
		var failure *ConfigError
		if errors.Is(err, context.DeadlineExceeded) {
			reason = WatchRescan
		} else if errors.As(err, &failure) && failure.kind == Limit {
			reason = WatchRescan
		} else if errors.As(err, &failure) && (failure.kind == SourceChanged || failure.kind == Missing) {
			reason = WatchChanged
		}
		// 来源事件只要求补读，不自动清除旧票据或发布业务配置；锁外发送可保留真实日志等待责任。
		_ = w.inbox.Notify(reason)
	}
	w.observe(0, err == nil, err)
}

// Reconcile 业务作用：在宿主完成来源变更授权后复验并切换观察基线，拒绝旧扫描覆盖新观察事实。
// 参数说明：
// - ctx：本次完整复验的取消和期限；观察器停止不提前释放仍在执行的调用。
// - candidate：同一加载器交付的新候选；宿主必须先执行固定来源、连接、信任和资源变更合同。
// 返回：完整复验且仍有切换资格时成功，只改变观察基线，不确认信号或应用资源；最多同时受理一个调用。
func (w *FileWatcher) Reconcile(ctx context.Context, candidate *FileConfig) (err error) {
	if w == nil || w.done == nil {
		return &ConfigError{kind: Invalid}
	}
	complete := false
	admitted := false
	defer func() {
		if !admitted {
			w.observe(1, complete, err)
		}
	}()
	if ctx == nil || candidate == nil || candidate.owner != w.loader.id {
		return &ConfigError{kind: Invalid}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	w.mu.Lock()
	// 停止先撤销切换资格，调用者等待取消或旧扫描完成都不能重新打开准入。
	if w.state.StopRequested || w.ctx.Err() != nil {
		w.mu.Unlock()
		return ErrFileWatcherStopped
	}
	if w.state.ReconcilePending || w.state.Revision == ^uint64(0) {
		w.mu.Unlock()
		return &ConfigError{kind: Limit}
	}
	w.state.ReconcilePending = true
	completion := make(chan struct{})
	w.reconcileDone = completion
	admitted = true
	w.mu.Unlock()
	// 终态日志仍属于当前受理责任，清理函数在观察日志之后才释放名额并通知关闭流程。
	defer func() {
		defer func() {
			w.mu.Lock()
			w.state.ReconcilePending = false
			w.mu.Unlock()
			close(completion)
		}()
		w.observe(1, complete, err)
	}()
	if err := w.loader.Revalidate(ctx, candidate); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	// 来源资格与实例准入必须在发布前再次成立，避免停止中的新候选取得观察控制权。
	if w.state.StopRequested || w.ctx.Err() != nil {
		return ErrFileWatcherStopped
	}
	w.current = candidate
	w.state.Revision++
	w.state.LastCheckOK = true
	w.state.Reason = ""
	complete = true
	return nil
}

// incrementWatchCount 业务作用：保留长期运行的累计观察事实，不让诊断计数回绕成较小值。
// 参数说明：
// - value：当前本地计数。
// 返回：递增值；达到 uint64 上限后保持饱和。
func incrementWatchCount(value uint64) uint64 {
	if value == ^uint64(0) {
		return value
	}
	return value + 1
}
