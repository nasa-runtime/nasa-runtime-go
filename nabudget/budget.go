// Package nabudget 提供不可延长的请求期限与随真实工作持有的进程内容量预算。
// 预算不足立即裁决；关闭准入不撤销已经发出的许可。
package nabudget

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"nasa/nalog"
)

var (
	ErrInvalid        = errors.New("nabudget: invalid budget configuration or amount")
	ErrFull           = errors.New("nabudget: capacity exhausted")
	ErrClosed         = errors.New("nabudget: admission closed")
	budgetLogger      = nalog.For("nabudget")
	budgetSequence    atomic.Uint64
	budgetConfigFault nalog.EventGate
)

// Snapshot 是同一锁内取得的容量事实，单位由该预算的创建者固定。
type Snapshot struct {
	OwnerID       uint64 // 当前进程内预算身份，零值尚未使用时为零。
	Capacity      int64  // 启动时固定的总容量，必须为正。
	InUse         int64  // 尚未释放的许可总量，包含等待者取消后的真实工作。
	Closed        bool   // 是否已经永久停止发放新许可。
	PendingEvents int    // 尚未返回的关闭或排干事件责任，不包含拒绝及各等待者自己的日志。
}

// Budget 是独立 owner 的硬容量上限；零值不接受工作，使用后不可复制。
type Budget struct {
	mu            sync.Mutex
	capacity      int64
	used          int64
	closed        bool
	changed       chan struct{}
	id            uint64
	delegated     bool
	finalizing    bool
	pendingEvents int
	rejections    [3]nalog.EventGate
	waitFault     nalog.EventGate
}

// Permit 的所有值副本共享释放状态，重复释放不会归还其它工作的容量。
type Permit struct {
	state *permitState
}

type permitState struct {
	once   sync.Once
	budget *Budget
	amount int64
}

// New 业务作用：建立固定容量并通过统一日志记录独立预算的生命周期。
// 参数说明：
// - capacity：正的任务数、字节数或其它统一计费单位。
// 返回：有效预算；容量非正时返回 ErrInvalid，事件同步输出，不应在宿主控制锁内调用。
func New(capacity int64) (*Budget, error) {
	return newBudget(capacity, false)
}

// NewDelegated 业务作用：为已有完整观测责任的组合 owner 提供不执行日志 I/O 的容量原语。
// 参数说明：
// - capacity：正的固定容量。
// 返回：容量语义相同的预算或 ErrInvalid；宿主必须在自身控制锁外记录拒绝、恢复、关闭和真实排干事件。
func NewDelegated(capacity int64) (*Budget, error) {
	return newBudget(capacity, true)
}

// newBudget 业务作用：冻结容量与观测责任，避免后续切换日志模式影响临界区语义。
// 参数说明：
// - capacity：正的总容量。
// - delegated：是否把事件责任明确交给组合 owner。
// 返回：尚未发放许可的预算或 ErrInvalid，不启动后台任务。
func newBudget(capacity int64, delegated bool) (*Budget, error) {
	if capacity <= 0 {
		if !delegated {
			if decision := budgetConfigFault.Failure(); decision.Emit {
				budgetLogger.Error("capacity budget configuration rejected", "operation", "capacity_config", "reason", "invalid_capacity", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		return nil, ErrInvalid
	}
	budget := &Budget{
		capacity:  capacity,
		changed:   make(chan struct{}),
		id:        budgetSequence.Add(1),
		delegated: delegated,
	}
	if !delegated {
		if decision := budgetConfigFault.Recovery(); decision.Emit {
			budgetLogger.Info("capacity configuration observed valid", "owner_id", budget.id, "operation", "capacity_config", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		budgetLogger.Info("capacity budget created", "owner_id", budget.id, "operation", "capacity_create", "state_sequence", 1, "capacity", capacity)
	}
	return budget, nil
}

// initializeLocked 业务作用：为零值预算建立固定观察身份与通知，仍保持其不接收工作的零容量。
// 参数说明: 无。
// 返回：无返回值；调用方持有 mu，不执行日志。
func (b *Budget) initializeLocked() {
	if b.changed == nil {
		b.changed = make(chan struct{})
		b.id = budgetSequence.Add(1)
	}
}

// TryAcquire 业务作用：在创建工作或分配正文之前原子取得容量，不建立容量等待队列。
// 参数说明：
// - amount：本次真实工作需要持续持有的正容量。
// 返回：唯一计费许可；关闭、非法数量或容量不足时拒绝；日志在锁外但仍包含在调用责任内。
func (b *Budget) TryAcquire(amount int64) (*Permit, error) {
	b.mu.Lock()
	b.initializeLocked()
	var err error
	switch {
	case amount <= 0 || amount > b.capacity:
		err = ErrInvalid
	case b.closed:
		// 已归还的容量不能重新授予旧 owner 权威，撤销与申请必须在同一门禁裁决。
		err = ErrClosed
	case amount > b.capacity-b.used:
		err = ErrFull
	default:
		b.used += amount
	}
	b.mu.Unlock()
	if err != nil {
		b.observeAcquire(err)
		return nil, err
	}
	permit := &Permit{
		state: &permitState{
			budget: b,
			amount: amount,
		},
	}
	// 先计入真实许可再观察恢复；日志阻塞时 Close 仍可撤权，Wait 仍能看见这份容量责任。
	b.observeAcquire(nil)
	return permit, nil
}

// Release 业务作用：在真实工作及其保留资源退出后归还一次容量，并观察最后的排干责任。
// 参数说明: 无。
// 返回：空许可无副作用；并发副本等待同一次归还及其终态日志返回，不重复归还其它容量。
func (p *Permit) Release() {
	if p == nil || p.state == nil {
		return
	}
	p.state.once.Do(func() {
		b := p.state.budget
		b.mu.Lock()
		b.used -= p.state.amount
		terminal := b.closed && b.used == 0 && !b.finalizing
		if terminal {
			b.finalizing = true
			if !b.delegated {
				b.pendingEvents++
			}
		}
		b.notifyLocked()
		b.mu.Unlock()
		if terminal && !b.delegated {
			defer b.finishObservation()
			b.observeDrained()
		}
	})
}

// Close 业务作用：先永久撤销新许可资格，再记录停止与可能已经完成的排干。
// 参数说明: 无。
// 返回：不等待仍持有的许可；首个关闭调用包含自身日志，重复调用不代替 Wait。
func (b *Budget) Close() {
	b.mu.Lock()
	b.initializeLocked()
	changed := !b.closed
	b.closed = true
	terminal := b.used == 0 && !b.finalizing
	if terminal {
		b.finalizing = true
	}
	if changed && !b.delegated {
		b.pendingEvents++
	}
	b.mu.Unlock()
	if !changed || b.delegated {
		return
	}
	// 状态在日志之前撤销；排干不能越过尚未返回的关闭或终态观察。
	defer b.finishObservation()
	state := b.Snapshot()
	budgetLogger.Info("capacity admission closed", "owner_id", state.OwnerID, "operation", "capacity_close", "state_sequence", 2, "in_use", state.InUse)
	if terminal {
		b.observeDrained()
	}
}

// Wait 业务作用：观察已发许可和关闭/排干日志全部结束，等待取消不释放许可或新建后台任务。
// 参数说明：
// - ctx：本次观察的取消与期限，不能为 nil；稳定排干前应先 Close。
// 返回：真实责任归零时成功；否则返回等待错误，可再次等待，已完成优先于同时可见的取消。
func (b *Budget) Wait(ctx context.Context) error {
	if ctx == nil {
		b.observeWait(ErrInvalid)
		return ErrInvalid
	}
	for {
		b.mu.Lock()
		complete := b.used == 0 && b.pendingEvents == 0
		changed := b.changed
		b.mu.Unlock()
		if complete {
			b.observeWait(nil)
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			b.mu.Lock()
			complete := b.used == 0 && b.pendingEvents == 0
			b.mu.Unlock()
			if complete {
				b.observeWait(nil)
				return nil
			}
			b.observeWait(ctx.Err())
			return ctx.Err()
		}
	}
}

// notifyLocked 业务作用：让等待者复验容量与终态输出，而不把通知本身当作排干证据。
// 参数说明: 无。
// 返回：替换一次通知通道；调用方持有 mu。
func (b *Budget) notifyLocked() {
	close(b.changed)
	b.changed = make(chan struct{})
}

// finishObservation 业务作用：日志实际返回后解除关闭或排干观察责任，允许等待者重新判定完成。
// 参数说明: 无。
// 返回：减少一个 PendingEvents 并通知等待者，不归还任何业务许可。
func (b *Budget) finishObservation() {
	b.mu.Lock()
	b.pendingEvents--
	b.notifyLocked()
	b.mu.Unlock()
}

// Snapshot 业务作用：提供真实工作与尚未返回的生命周期输出所占责任。
// 参数说明: 无。
// 返回：独立快照，不授予关闭或释放其它许可的权限。
func (b *Budget) Snapshot() Snapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	return Snapshot{
		OwnerID:       b.id,
		Capacity:      b.capacity,
		InUse:         b.used,
		Closed:        b.closed,
		PendingEvents: b.pendingEvents,
	}
}

// observeAcquire 业务作用：有界记录非法数量、容量与关闭拒绝，成功只观察可恢复的申请条件。
// 参数说明：
// - err：固定申请结果；nil 表示已取得许可。
// 返回：独立预算通过 nalog 输出，委托预算由宿主负责；不持预算锁执行 I/O。
func (b *Budget) observeAcquire(err error) {
	if b.delegated {
		return
	}
	state := b.Snapshot()
	if err == nil {
		for index := range 2 {
			if decision := b.rejections[index].Recovery(); decision.Emit {
				budgetLogger.Info("capacity acquisition observed success", "owner_id", state.OwnerID, "operation", "capacity_acquire", "result", "accepted", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		return
	}
	index, reason := 0, "invalid_amount"
	if err == ErrFull {
		index, reason = 1, "capacity_full"
	} else if err == ErrClosed {
		index, reason = 2, "admission_closed"
	}
	if decision := b.rejections[index].Failure(); decision.Emit {
		budgetLogger.Warn("capacity acquisition rejected", "owner_id", state.OwnerID, "operation", "capacity_acquire", "reason", reason, "in_use", state.InUse, "capacity", state.Capacity, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observeWait 业务作用：记录真实责任未结束时的等待耗尽和后续完成观察。
// 参数说明：
// - err：本次等待错误或 nil 完成，不包含业务错误正文。
// 返回：固定限频 WARN 与完成 INFO，不改变许可或停止状态。
func (b *Budget) observeWait(err error) {
	if b.delegated {
		return
	}
	state := b.Snapshot()
	if err == nil {
		if decision := b.waitFault.Recovery(); decision.Emit {
			budgetLogger.Info("capacity wait observed completion", "owner_id", state.OwnerID, "operation", "capacity_wait", "result", "completed", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := b.waitFault.Failure(); decision.Emit {
		reason := "wait_canceled"
		if errors.Is(err, context.DeadlineExceeded) {
			reason = "wait_deadline"
		} else if err == ErrInvalid {
			reason = "context_missing"
		}
		budgetLogger.Warn("capacity wait incomplete", "owner_id", state.OwnerID, "operation", "capacity_wait", "reason", reason, "in_use", state.InUse, "pending_events", state.PendingEvents, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observeDrained 业务作用：记录最后许可归还事实，保留未恢复拒绝的抑制摘要。
// 参数说明: 无。
// 返回：终态 INFO；真正 Wait 完成还须等待该日志与并发 Close 的日志返回。
func (b *Budget) observeDrained() {
	state := b.Snapshot()
	budgetLogger.Info("capacity permits drained", "owner_id", state.OwnerID, "operation", "capacity_drained", "state_sequence", 3, "capacity", state.Capacity, "invalid_suppressed", b.rejections[0].Snapshot().Suppressed, "full_suppressed", b.rejections[1].Snapshot().Suppressed, "closed_suppressed", b.rejections[2].Snapshot().Suppressed)
}
