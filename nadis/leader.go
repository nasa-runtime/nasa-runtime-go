package nadis

import (
	"context"
	"errors"
	"sync"
	"time"
)

var (
	ErrLeaderConfiguration = errors.New("nadis: invalid leader configuration")
	ErrLeaderExited        = errors.New("nadis: election exited abnormally")
)

const maxLeaderPeriod = 365 * 24 * time.Hour

// Leader 持有原分布式锁、任期取消和独占竞选任务。领导权是本地快照，业务仍须幂等并在排他写入处使用外部 fencing。
type Leader struct {
	locker *Locker
	key    string
	period time.Duration

	mu         sync.Mutex
	held       *Lock
	termCtx    context.Context
	termCancel context.CancelFunc
	running    bool
	stopped    bool
	failure    error

	cancel context.CancelFunc
	done   chan struct{}
}

// Elect 业务作用：立即安排基于原共享锁的竞选，取得实际锁前不授予本地任期。
// 参数说明：
// - locker：持有原 Redis 来源和固定锁命名空间的工厂。
// - key：全部竞选者共同约定的原业务键。
// - period：竞选重试周期，收敛到一毫秒至 365 天。
// 返回：独占竞选任务的句柄。来源非法时返回已经完成且可观察原错误的句柄。
func Elect(locker *Locker, key string, period time.Duration) *Leader {
	ctx, cancel := context.WithCancel(context.Background())
	l := &Leader{
		locker: locker,
		key:    key,
		period: min(max(period, time.Millisecond), maxLeaderPeriod),
		cancel: cancel,
		done:   make(chan struct{}),
	}
	if locker == nil || locker.client == nil {
		l.failure = ErrLeaderConfiguration
		l.stopped = true
		cancel()
		close(l.done)
		return l
	}
	go l.electionLoop(ctx)
	return l
}

// IsRunning 业务作用：观察原竞选任务仍在运行，避免把本地任期或历史连接成功当成任务存活证明。
// 参数说明: 无。
// 返回：实际启动且未止流或退出时为真，不消耗 Redis 命令。
func (l *Leader) IsRunning() bool {
	if l == nil {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.running && !l.stopped
}

// IsLeader 业务作用：读取当前是否具备本地任期接纳资格。
// 参数说明: 无。
// 返回：正在竞选、未止流且原锁尚无失权证据时为真，不代替外部排他验证。
func (l *Leader) IsLeader() bool {
	_, _, valid := l.activeTerm()
	return valid
}

// FencingToken 业务作用：读取原本地任期所关联的锁序号。
// 参数说明: 无。
// 返回：本进程取得该锁时的原标识及有效状态。跨进程排他需要外部持久权威。
func (l *Leader) FencingToken() (uint64, bool) {
	_, token, valid := l.activeTerm()
	return token, valid
}

// RunIfLeader 业务作用：在观测到当前本地任期时受理一次幂等任务。
// 参数说明：
// - f：同步实际任务，业务自身承担操作幂等。
// 返回：开始并执行了任务时为真；任期中途变化并不打断这个兼容入口。
func (l *Leader) RunIfLeader(f func()) bool {
	return l.RunIfLeaderCancellable(func(context.Context) {
		f()
	})
}

// RunIfLeaderCancellable 业务作用：为兼容调用交付当前原任期的协作取消范围。
// 参数说明：
// - f：收到任期 context 的同步正文，退出前仍由原调用者持有。
// 返回：实际进入正文时为真；失权取消已开始任务的原 context。
func (l *Leader) RunIfLeaderCancellable(f func(context.Context)) bool {
	term, _, valid := l.activeTerm()
	if !valid || term.Err() != nil {
		return false
	}
	f(term)
	return true
}

// RunTerm 业务作用：在当前任期和调用方共同许可中执行完整同步任务，并复核完成时仍属同一任期。
// 参数说明：
// - ctx：原调用取消与期限。
// - work：同步任务，仅在已有本地任期时运行，应响应 context 取消并校验排他写入权。
// 返回：同一任期结束时为真并交付业务结果。失权则为 false，可能已发送的外部动作不据此判定。
func (l *Leader) RunTerm(ctx context.Context, work func(context.Context) error) (bool, error) {
	if ctx == nil || work == nil {
		return false, ErrLeaderConfiguration
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	term, _, valid := l.activeTerm()
	if !valid {
		return false, nil
	}
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	watch := context.AfterFunc(term, cancel)
	defer watch()
	// 建立任期取消连接后复查原状态，避免把已经终止的任期交给新业务。
	if term.Err() != nil {
		return false, nil
	}
	err := work(call)
	if canceled := ctx.Err(); canceled != nil {
		return false, canceled
	}
	if current, _, valid := l.activeTerm(); !valid || current != term {
		// 失权后不再把完成解释为任内结果，真实正文已经在当前调用中退出。
		return false, nil
	}
	return true, err
}

// BeginShutdown 业务作用：立即撤销当前本地任期和后续竞选，实际释放继续由原任务执行。
// 参数说明: 无。
// 返回：无。已运行任务收到原任期取消，远端锁仍需等待真实释放或自然期限。
func (l *Leader) BeginShutdown() {
	if l == nil || l.done == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped {
		return
	}
	// 同一锁撤销任期和新接纳；不会等实际 Redis 命令后才提示业务失权。
	l.stopped = true
	if l.termCancel != nil {
		l.termCancel()
	}
	l.cancel()
}

// Wait 业务作用：观察原竞选与实际锁看门狗完成，不改变当前任期状态。
// 参数说明：
// - ctx：本次观察原任务结束的期限。
// 返回：原结束结果或本次等待错误，可重复等待。
func (l *Leader) Wait(ctx context.Context) error {
	if ctx == nil {
		return ErrLeaderConfiguration
	}
	if l == nil || l.done == nil {
		return nil
	}
	select {
	case <-l.done:
		return l.failure
	case <-ctx.Done():
		select {
		case <-l.done:
			return l.failure
		default:
			return ctx.Err()
		}
	}
}

// Close 业务作用：永久止流并观察真实竞选退出，有限等待不能释放仍被底层方法使用的连接。
// 参数说明：
// - ctx：本次退出观察预算。
// 返回：原任务真实退出结果；超时后仍可重试观察。
func (l *Leader) Close(ctx context.Context) error {
	l.BeginShutdown()
	return l.Wait(ctx)
}

// Shutdown 业务作用：保留既有兼容入口，通知永久停止并在调用期限内等待原竞选。
// 参数说明：
// - ctx：退出观察预算。需要识别真实结束或失败时由宿主使用 Close。
// 返回：无。
func (l *Leader) Shutdown(ctx context.Context) {
	_ = l.Close(ctx)
}

// activeTerm 业务作用：在线性化点同时验证原竞选、当前锁和看门狗退出证据。
// 参数说明: 无。
// 返回：可协作取消的原任期及本地序号，失权后拒绝新工作。
func (l *Leader) activeTerm() (context.Context, uint64, bool) {
	if l == nil {
		return nil, 0, false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	lock := l.held
	if !l.running || l.stopped || lock == nil || lock.Lost() {
		return nil, 0, false
	}
	select {
	case <-lock.watchDone:
		// 续租任务退出后已经无法维护本地任期，即使尚未被竞选循环处理也拒绝接纳。
		return nil, 0, false
	default:
		return l.termCtx, lock.FencingToken(), true
	}
}

// electionLoop 业务作用：按实际抢锁回执发布本地任期，并由原看门狗退出证据直接唤醒失权处理。
// 参数说明：
// - ctx：原竞选生命周期的独立停止范围。
// 返回：无。真实任期撤销、解锁和看门狗全部结束后才公布竞选已退出。
func (l *Leader) electionLoop(ctx context.Context) {
	normal := false
	defer close(l.done)
	defer func() {
		if recovered := recover(); recovered != nil || !normal {
			l.failure = ErrLeaderExited
		}
		l.BeginShutdown()
		l.mu.Lock()
		l.running = false
		l.mu.Unlock()
	}()
	defer func() {
		releaseLeaderLock(l.takeTerm())
	}()
	l.mu.Lock()
	l.running = true
	l.mu.Unlock()
	retry := time.NewTimer(0)
	defer retry.Stop()
	var lost <-chan struct{}
	for {
		if ctx.Err() != nil {
			normal = true
			return
		}
		select {
		case <-ctx.Done():
			normal = true
			return
		case <-lost:
			// 原看门狗失权或异常退出时立即取消旧工作，后续竞选沿原周期取得新租约。
			releaseLeaderLock(l.takeTerm())
			lost = nil
		case <-retry.C:
			if lost == nil && ctx.Err() == nil {
				lock, err := l.locker.Acquire(ctx, l.key, LockOptions{})
				if err == nil && lock != nil {
					if l.beginTerm(lock) {
						lost = lock.watchDone
					} else {
						// 停止先于迟到的抢锁成功时不能发布任期，但该真实锁仍须归还。
						releaseLeaderLock(lock)
					}
				}
			}
			retry.Reset(l.period)
		}
	}
}

// beginTerm 业务作用：只有同代未止流且新取得的原看门狗仍有资格，才发布可取消任期。
// 参数说明：
// - lock：本轮 Redis 确认实际取得的锁。
// 返回：任期交付时为真；拒绝时由原调用者归还已取得锁。
func (l *Leader) beginTerm(lock *Lock) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped || lock.Lost() {
		return false
	}
	select {
	case <-lock.watchDone:
		return false
	default:
	}
	// 固定原锁及独立任期后才对读方可见，后续接任不能沿用已经取消的 context。
	l.termCtx, l.termCancel = context.WithCancel(context.Background())
	l.held = lock
	return true
}

// takeTerm 业务作用：收回原任期及其发布权，把实际释放交还给竞选任务。
// 参数说明: 无。
// 返回：当前原锁，任期取消在调用任何 Redis 解锁前已同步发布。
func (l *Leader) takeTerm() *Lock {
	l.mu.Lock()
	defer l.mu.Unlock()
	lock := l.held
	l.held = nil
	if l.termCancel != nil {
		l.termCancel()
		l.termCancel = nil
		l.termCtx = nil
	}
	return lock
}

// releaseLeaderLock 业务作用：用原 holder 判定并尝试归还 Redis 租约，继续等待看门狗实际退出。
// 参数说明：
// - lock：已经原子移出本地任期的原锁。
// 返回：无。结果未知时租约期限兜底，不重新打开任期或重试原解锁。
func releaseLeaderLock(lock *Lock) {
	if lock == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	defer func() {
		// 解锁方法异常退出时也必须停止并等待原续租任务，避免无人接管的看门狗继续持锁。
		lock.cancelWatch()
		<-lock.watchDone
	}()
	// 原任期已经收回，用同一 holder 的条件脚本释放，不能解除其它节点后来取得的租约。
	_ = lock.Unlock(ctx)
}
