package natx

import (
	"context"
	"errors"
)

// MaxAfterCommitCallbacks 限制一笔物理事务持有的通知闭包数量，同源嵌套共用此上限。
const MaxAfterCommitCallbacks = 64

var (
	ErrCallbackLimit     = errors.New("natx: after-commit callback capacity exhausted")
	ErrCommitUnconfirmed = errors.New("natx: callback skipped without confirmed commit")
	ErrCallbackPanic     = errors.New("natx: after-commit callback panicked")
	ErrCallbackExit      = errors.New("natx: after-commit callback exited without returning")
)

// Notification 保存一次提交后通知的独立结果；通知失败不改变 Run 的提交事实。
// 它不持久化，不保证进程退出后的投递；需要可靠投递时应在业务事务内记录 Outbox。
type Notification struct {
	state *notificationState
}

type notificationState struct {
	callback func(context.Context) error
	done     chan struct{}
	err      error
}

// AfterCommit 的业务作用：在当前事务中登记有界通知，仅在最外层确认提交后执行。
// 参数说明:
//   - ctx: 当前事务传播的 context。
//   - callback: 收到原调用 context 的通知闭包，不携带已结束的事务 context。
//
// 返回: 成功返回可等待的独立通知结果；缺少事务、作用域关闭或容量不足时拒绝。
// 容量不足会使当前事务只能回滚，避免部分登记的通知集合随业务提交。
func AfterCommit(ctx context.Context, callback func(context.Context) error) (*Notification, error) {
	if ctx == nil || callback == nil {
		return nil, ErrInvalidCall
	}
	state := fromCtx(ctx)
	if state == nil {
		return nil, ErrNoTx
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.closed {
		return nil, ErrTxClosed
	}
	if len(state.notifications) >= MaxAfterCommitCallbacks {
		// 不接受超出预算的副作用集合；即使调用方吞掉登记失败，外层也不能提交半套通知意图。
		if state.cause == nil {
			state.cause = ErrCallbackLimit
		}
		return nil, ErrCallbackLimit
	}
	notification := &notificationState{
		callback: callback,
		done:     make(chan struct{}),
	}
	state.notifications = append(state.notifications, notification)
	return &Notification{state: notification}, nil
}

// Wait 的业务作用：观察通知本身的完成结果，而不把等待取消当作通知结束。
// 参数说明:
//   - ctx: 本次等待的期限；不得在登记它的事务闭包中等待提交后通知。
//
// 返回: 通知正常结束为 nil，未确认提交则为 ErrCommitUnconfirmed，失败保留通知错误。
// 等待取消不取消底层通知，可以再次等待；零值通知返回 ErrInvalidCall。
func (n *Notification) Wait(ctx context.Context) error {
	if ctx == nil || n == nil || n.state == nil {
		return ErrInvalidCall
	}
	select {
	case <-n.state.done:
		return n.state.err
	default:
	}
	select {
	case <-n.state.done:
		return n.state.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// takeNotifications 的业务作用：从已封闭事务中移出通知，避免逃逸 context 长期持有业务闭包。
// 参数说明: 无。
// 返回: 登记顺序的通知集合；同一集合只会移出一次。
func (s *txState) takeNotifications() []*notificationState {
	s.mu.Lock()
	defer s.mu.Unlock()
	notifications := s.notifications
	s.notifications = nil
	return notifications
}

// skipNotifications 的业务作用：在提交未获确认时结束通知等待，不触发任何外部副作用。
// 参数说明: 无。
// 返回: 尚未取出的通知均以 ErrCommitUnconfirmed 结束，业务闭包引用被释放。
func (s *txState) skipNotifications() {
	for _, notification := range s.takeNotifications() {
		notification.callback = nil
		notification.err = ErrCommitUnconfirmed
		close(notification.done)
	}
}

// runNotifications 的业务作用：在物理提交与连接归还后，按登记顺序等待每个通知真实退出。
// 参数说明:
//   - ctx: 原调用 context，不包含此笔已结束事务。
//
// 返回: 所有通知已完成；错误、panic 和 Goexit 仅记录在各自结果中，不改变已提交事实。
func (s *txState) runNotifications(ctx context.Context) {
	for _, notification := range s.takeNotifications() {
		// 独立执行栈隔离 Goexit，当前事务调用仍持有责任并等待真实退出，不能只启动后即返回。
		go notification.run(ctx)
		<-notification.done
	}
}

// run 的业务作用：将通知的正常返回、panic 与 Goexit 收敛为独立可观察结果。
// 参数说明:
//   - ctx: 通知的协作取消 context。
//
// 返回: 真实退出后发布通知结果；不自动重试，不记录可能敏感的 panic 正文。
func (n *notificationState) run(ctx context.Context) {
	returned := false
	defer func() {
		if value := recover(); value != nil {
			n.err = ErrCallbackPanic
		} else if !returned {
			n.err = ErrCallbackExit
		}
		n.callback = nil
		close(n.done)
	}()
	n.err = n.callback(ctx)
	returned = true
}
