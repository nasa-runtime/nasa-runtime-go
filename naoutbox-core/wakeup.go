package naoutbox_core

import (
	"context"
	"errors"
	"sync"

	"nasa/nalog"
)

var (
	ErrWakeupInvalid     = errors.New("outbox: invalid commit wakeup call")
	ErrWakeupCapacity    = errors.New("outbox: commit wakeup waiter capacity exhausted")
	ErrWakeupBusy        = errors.New("outbox: commit wakeup publication still active")
	ErrWakeupStopped     = errors.New("outbox: commit wakeup stopped")
	ErrWakeupExhausted   = errors.New("outbox: commit wakeup generation exhausted")
	ErrWakeupObservation = errors.New("outbox: commit wakeup retirement observation interrupted")
	ErrWakeupUnavailable = errors.New("outbox: commit wakeup not configured")
)

type CommitWakeupConfig struct {
	SourceGeneration uint64
	MaxWaiters       int
}

// CommitCursor只标记原实例已观察的提示代际，不能用作持久checkpoint或数据库提交证据。
type CommitCursor struct {
	owner      *commitWakeupState
	generation uint64
}

type CommitWakeupSnapshot struct {
	Valid            bool
	SourceGeneration uint64
	Generation       uint64
	Waiters          int
	Publishing       bool
	Stopped          bool
	Drained          bool
	CloseFailed      bool
}

// CommitWakeup持有显式进程内提示来源；值副本共享原状态，不持有数据库或日志manager。
type CommitWakeup struct {
	state *commitWakeupState
}

type commitWakeupState struct {
	mu               sync.Mutex
	sourceGeneration uint64
	maxWaiters       int
	generation       uint64
	changed          chan struct{}
	idle             chan struct{}
	done             chan struct{}
	waiters          int
	publishing       bool
	stopped          bool
	drained          bool
	closeErr         error
	faults           [2][6]nalog.EventGate
	closeWait        nalog.EventGate
}

// NewCommitWakeup 业务作用：创建绑定原SQL来源代际的有界提示所有者，不建立全局注册表或后台轮询。
// 参数说明：
// - ctx：准备和观察共用的原期限。
// - config：非零原来源代际，等待者容量1至1024。
// 返回：代际0的独立实例；非法配置或交付前取消返回错误，不遗留后台执行者。
func NewCommitWakeup(ctx context.Context, config CommitWakeupConfig) (*CommitWakeup, error) {
	if ctx == nil || config.SourceGeneration == 0 || config.MaxWaiters < 1 || config.MaxWaiters > 1024 {
		observeWakeupConfiguration(ErrWakeupInvalid)
		return nil, ErrWakeupInvalid
	}
	if err := ctx.Err(); err != nil {
		observeWakeupConfiguration(err)
		return nil, err
	}
	idle := make(chan struct{})
	close(idle)
	state := &commitWakeupState{
		sourceGeneration: config.SourceGeneration,
		maxWaiters:       config.MaxWaiters,
		changed:          make(chan struct{}),
		idle:             idle,
		done:             make(chan struct{}),
	}
	observeWakeupConfiguration(nil)
	outboxLogger.Info("commit wakeup prepared", "operation", "commit_wakeup_create", "source_generation", config.SourceGeneration, "max_waiters", config.MaxWaiters)
	// 未交付候选没有协程或外部资源；观察耗尽原预算时不能交付新的使用资格。
	if err := ctx.Err(); err != nil {
		observeWakeupConfiguration(err)
		return nil, err
	}
	return &CommitWakeup{state: state}, nil
}

// Generation 业务作用：读取游标已观察的本地代际，供宿主判断提示推进，不表达事件数量。
// 参数说明: 无。
// 返回：局部单调代际；零值为0但不能用于有效等待。
func (c CommitCursor) Generation() uint64 {
	return c.generation
}

// SourceGeneration 业务作用：读取准备时冻结的来源代际，供适配器拒绝跨来源连接。
// 参数说明: 无。
// 返回：有效实例的原代际；nil或零值为0。
func (w *CommitWakeup) SourceGeneration() uint64 {
	if w == nil || w.state == nil {
		return 0
	}
	return w.state.sourceGeneration
}

// Snapshot 业务作用：观察提示及真实在途责任，不暴露事件、游标所有者或数据库连接。
// 参数说明: 无。
// 返回：控制锁内的数量快照；Drained仅在实际操作及退役日志结束后成立，失败另由CloseFailed说明。
func (w *CommitWakeup) Snapshot() CommitWakeupSnapshot {
	if w == nil || w.state == nil {
		return CommitWakeupSnapshot{}
	}
	return w.state.snapshot()
}

// snapshot 业务作用：从同一门禁读取所有者数量与关闭事实，避免跨字段拼接不一致状态。
// 参数说明: 无。
// 返回：独立值快照，不执行日志或context方法。
func (s *commitWakeupState) snapshot() CommitWakeupSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return CommitWakeupSnapshot{
		Valid:            true,
		SourceGeneration: s.sourceGeneration,
		Generation:       s.generation,
		Waiters:          s.waiters,
		Publishing:       s.publishing,
		Stopped:          s.stopped,
		Drained:          s.drained,
		CloseFailed:      s.closeErr != nil,
	}
}

// NotifyCommitted 业务作用：由持久适配器在确认提交后推进本地提示，不提供SQL提交判定或可靠投递。
// 参数说明：
// - ctx：原提交后回调的context，不因通知重新延长期限。
// 返回：成功发布的游标；取消、停止或已有发布仍在观察时拒绝，提示丢失须由周期持久轮询补足。
func (w *CommitWakeup) NotifyCommitted(ctx context.Context) (cursor CommitCursor, err error) {
	if w == nil || w.state == nil || ctx == nil {
		observeInvalidWakeup()
		return CommitCursor{}, ErrWakeupInvalid
	}
	s := w.state
	if err := ctx.Err(); err != nil {
		s.observe(err, 0)
		return CommitCursor{}, err
	}
	if err := s.enterPublisher(); err != nil {
		s.observe(err, 0)
		return CommitCursor{}, err
	}
	defer s.leave(true)
	err = ErrInterrupted
	defer func() {
		s.observe(err, 0)
	}()
	if err := ctx.Err(); err != nil {
		return CommitCursor{}, err
	}
	s.mu.Lock()
	if s.stopped {
		// 停止先撤销发布资格，即使此调用此前已取得额度也不能在停止后推进代际。
		s.mu.Unlock()
		return CommitCursor{}, ErrWakeupStopped
	}
	if s.generation == ^uint64(0) {
		// 不能回绕而使旧游标重新有效；先保护及唤醒等待者，再在锁外完成退役观察。
		idle := s.stopLocked()
		s.mu.Unlock()
		go s.retire(idle)
		return CommitCursor{}, ErrWakeupExhausted
	}
	s.generation++
	cursor = CommitCursor{
		owner:      s,
		generation: s.generation,
	}
	previous := s.changed
	s.changed = make(chan struct{})
	// 代际发布与唤醒处于同一门禁，等待者不会在两者之间漏掉一次提示。
	close(previous)
	s.mu.Unlock()
	return cursor, nil
}

// enterPublisher 业务作用：即时占用唯一发布责任，将最终观察也包含在互斥范围内。
// 参数说明: 无。
// 返回：成功后调用方必须真实leave；停止或忙时不排队。
func (s *commitWakeupState) enterPublisher() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return ErrWakeupStopped
	}
	if s.publishing {
		return ErrWakeupBusy
	}
	if s.waiters == 0 {
		s.idle = make(chan struct{})
	}
	s.publishing = true
	return nil
}

// leave 业务作用：在同步等待、派生defer及最终观察结束后归还真实额度。
// 参数说明：
// - publisher：本次是否持有唯一发布额度；否则归还一个等待额度。
// 返回：最后一个真实责任退出时才解除退役等待，不修改已经发布的代际。
func (s *commitWakeupState) leave(publisher bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if publisher {
		s.publishing = false
	} else {
		s.waiters--
	}
	if s.waiters == 0 && !s.publishing {
		close(s.idle)
	}
}
