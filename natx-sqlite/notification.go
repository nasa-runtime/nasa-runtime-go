package natxsqlite

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"nasa/nalog"
)

// MaxAfterCommitCallbacks限制同一物理事务及全部同源嵌套持有的动作数，超量登记使原事务只能回滚。
const MaxAfterCommitCallbacks = 64

var ErrCallbackInvalid = errors.New("natx-sqlite: invalid after-commit callback")
var ErrCallbackLimit = errors.New("natx-sqlite: after-commit callback capacity exhausted")
var ErrCommitUnconfirmed = errors.New("natx-sqlite: callback skipped without confirmed commit")
var ErrCallbackNotStarted = errors.New("natx-sqlite: callback budget expired before start")
var ErrCallbackPanic = errors.New("natx-sqlite: after-commit callback panicked")
var ErrCallbackExit = errors.New("natx-sqlite: after-commit callback exited without returning")

var notificationFaults [5]nalog.EventGate

// Notification 只保存单条提交后动作的独立完成结果，不代表持久投递或数据库提交回执。
type Notification struct {
	state *notificationState
}

type notificationState struct {
	callback func(context.Context) error
	key      any
	sourceID uint64
	slot     int
	done     chan struct{}
	err      error
}

// AfterCommit 业务作用：在原同源环境事务内登记有界提交后动作，登记失败保留原事务rollback-only。
// 参数说明：
// - ctx：必须传播活跃原同源事务身份，普通借用、跨源、跨后端与旧封闭域均拒绝。
// - callback：确认提交且物理连接归还后同步等待的动作，收到无事务标记与业务值的独立标准context。
// 返回：登记成功交付独立结果；回滚或未确认提交时跳过，回调失败不改提交事实，不自动重试或持久化意图。
func (s *DataSource) AfterCommit(ctx context.Context, callback func(context.Context) error) (*Notification, error) {
	return s.registerAfterCommit(ctx, nil, callback, false)
}

// registerAfterCommit 业务作用：在原来源Join责任内共用普通与去重动作登记，封闭与首次失败优先于已有身份复用。
// 参数说明：
// - ctx：活跃原同源事务context，缺失或冲突不能回退为独立执行。
// - key：去重入口的稳定非零大小对象指针，普通入口为nil。
// - callback：首次登记后保留的动作，不能在门禁内执行。
// - once：是否要求合法指针并复用原动作状态。
// 返回：共享或新登记的独立结果；无效意图与新动作超量先撤销原提交资格，重复身份不消耗新增容量。
func (s *DataSource) registerAfterCommit(ctx context.Context, key any, callback func(context.Context) error, once bool) (*Notification, error) {
	var notification *Notification
	err := s.JoinTransaction(ctx, func(bound context.Context) error {
		// JoinTransaction已经冻结原来源并登记真实凭证，不能因回调参数无效绕过原事务的失权责任。
		transaction := borrowFromContext(bound).transaction
		scope := transaction.scope
		valid := callback != nil && (!once || validNotificationKey(key))
		scope.mu.Lock()
		var cause error
		if scope.sealed {
			cause = ErrBorrowClosed
		} else if scope.failure != nil {
			cause = scope.failure
		} else if !valid {
			cause = scope.refuseLocked(ErrCallbackInvalid)
		} else if once {
			for _, registered := range transaction.notifications {
				if registered.key == key {
					notification = &Notification{state: registered}
					break
				}
			}
		}
		if cause == nil && notification == nil && len(transaction.notifications) >= MaxAfterCommitCallbacks {
			// 动作集合不可部分登记后仍提交业务，超限先撤销原提交资格，不在门禁内执行任何闭包。
			cause = scope.refuseLocked(ErrCallbackLimit)
		} else if cause == nil && notification == nil {
			state := &notificationState{
				callback: callback,
				key:      key,
				sourceID: scope.source.identity.OwnerID,
				slot:     len(transaction.notifications),
				done:     make(chan struct{}),
			}
			transaction.notifications = append(transaction.notifications, state)
			notification = &Notification{state: state}
		}
		scope.mu.Unlock()
		if cause == nil {
			fileLogger.Debug("SQLite after-commit callback registered", "operation", "after_commit_registered", "source_id", scope.source.identity.OwnerID, "callback_slot", notification.state.slot)
		}
		return cause
	})
	if err != nil {
		return nil, err
	}
	return notification, nil
}

// Wait 业务作用：独立观察提交后动作及其诊断真实完成，等待取消不改变底层动作或事务事实。
// 参数说明：
// - ctx：本次等待的独立预算，不得在登记动作的事务正文中同步等待它。
// 返回：成功为nil，未确认提交或未启动为固定错误，回调普通失败保留原引用；零值拒绝，超时可再次等待。
func (n *Notification) Wait(ctx context.Context) error {
	if n == nil || n.state == nil || ctx == nil {
		return ErrCallbackInvalid
	}
	state := n.state
	select {
	case <-state.done:
		return state.err
	default:
	}
	select {
	case <-state.done:
		return state.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// finishNotifications 业务作用：在事务与物理借用实际收口后处理一次动作集合，来源责任仍持续到全部动作和诊断退出。
// 参数说明：
// - budget：原事务首次捕获的取消通知及绝对期限，不重新调用宿主context方法建立回调预算。
// 返回：存在登记时为true且动作各自真实完成或跳过；仅确认提交才启动，所有动作共享原剩余期限与五秒上限，不强制结束在途闭包。
func (t *transactionState) finishNotifications(budget dataSourceBudget) (handled bool) {
	t.scope.mu.Lock()
	notifications := t.notifications
	t.notifications = nil
	t.scope.mu.Unlock()
	handled = len(notifications) != 0
	next := 0
	skipped := ErrCommitUnconfirmed
	defer func() {
		for ; next < len(notifications); next++ {
			notification := notifications[next]
			// 独立栈隔离诊断panic与Goexit，但当前来源继续等待真实退出，不能把跳过记录变成遗留任务。
			go notification.complete(nil, skipped)
			<-notification.done
		}
	}()
	if t.commit != CommitConfirmed || len(notifications) == 0 {
		return
	}
	skipped = ErrCallbackNotStarted
	deadline := minTime(budget.deadline, time.Now().Add(transactionCleanupTimeout))
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		defer cancel()
		select {
		case <-ctx.Done():
		case <-budget.done:
		case <-t.scope.source.stopped:
		}
	}()
	defer func() {
		cancel()
		<-watchDone
	}()
	for next < len(notifications) {
		// 共享预算耗尽或来源已停止时不再启动新的外部动作；已运行者仍须等其全部defer真实退出。
		select {
		case <-budget.done:
			cancel()
		default:
		}
		select {
		case <-t.scope.source.stopped:
			cancel()
		default:
		}
		if ctx.Err() != nil || !time.Now().Before(deadline) {
			return
		}
		notification := notifications[next]
		go notification.complete(ctx, nil)
		<-notification.done
		next++
	}
	return
}

// complete 业务作用：隔离单条动作的普通错误、panic与Goexit，真实退出后发布独立结果，不影响已经确认的提交。
// 参数说明：
// - ctx：非nil时允许执行原动作的独立共享预算，nil表示不启动。
// - skipped：未启动时的固定原因，不携带业务材料。
// 返回：发布done并清除闭包引用；所有诊断只用固定来源、槽位和类别，诊断异常同样不能升级为事务失败。
func (n *notificationState) complete(ctx context.Context, skipped error) {
	n.err = ErrCallbackExit
	defer func() {
		defer func() {
			n.callback = nil
			n.key = nil
			close(n.done)
		}()
		// 回调栈已经与事务裁决隔离，诊断异常只结束本条诊断，完成责任仍由外层defer发布。
		defer func() {
			_ = recover()
		}()
		n.observe()
	}()
	if ctx == nil {
		n.err = skipped
		return
	}
	if ctx.Err() != nil {
		n.err = ErrCallbackNotStarted
		return
	}
	returned := false
	func() {
		defer func() {
			if !returned {
				_ = recover()
			}
		}()
		n.err = n.callback(ctx)
		returned = true
	}()
	if !returned {
		// 内层recover后还能继续才是panic，包括旧nil行为；Goexit不会继续，保留外层初始Exit类别。
		n.err = ErrCallbackPanic
	}
}

// observe 业务作用：记录提交后动作的独立终态与后续恢复，不格式化回调原因或异常值。
// 参数说明: 无。
// 返回：真实成功与恢复INFO，跳过或取消WARN，动作失败或异常ERROR；固定有界门禁在锁外输出。
func (n *notificationState) observe() {
	if n.err == nil {
		fileLogger.Info("SQLite after-commit callback completed", "operation", "after_commit_completed", "source_id", n.sourceID, "callback_slot", n.slot)
		for index := range notificationFaults {
			if decision := notificationFaults[index].Recovery(); decision.Emit {
				fileLogger.Info("SQLite after-commit callbacks recovered", "operation", "after_commit_recovered", "source_id", n.sourceID, "category", index, "suppressed", decision.Suppressed)
			}
		}
		return
	}
	category, level := 0, slog.LevelError
	switch n.err {
	case ErrCommitUnconfirmed, ErrCallbackNotStarted:
		category, level = 1, slog.LevelWarn
	case context.Canceled, context.DeadlineExceeded:
		category, level = 2, slog.LevelWarn
	case ErrCallbackPanic:
		category = 3
	case ErrCallbackExit:
		category = 4
	}
	if decision := notificationFaults[category].Failure(); decision.Emit {
		fileLogger.Log(context.Background(), level, "SQLite after-commit callback rejected", "operation", "after_commit_rejected", "source_id", n.sourceID, "callback_slot", n.slot, "category", category, "suppressed", decision.Suppressed)
	}
}

// String 业务作用：默认格式化不展开动作、来源或业务失败引用。
// 参数说明: 无。
// 返回：固定类型摘要。
func (n Notification) String() string {
	return "natxsqlite.Notification"
}

// GoString 业务作用：详细格式化保持提交后动作和结果材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (n Notification) GoString() string {
	return n.String()
}

// LogValue 业务作用：结构化日志不递归展开通知对象。
// 参数说明: 无。
// 返回：固定类型文本。
func (n Notification) LogValue() slog.Value {
	return slog.StringValue(n.String())
}
