package natx

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"nasa/nalog"
)

var ErrTxConnectionBusy = errors.New("natx: transaction connection already borrowed")
var transactionConnectionFaults [5]nalog.EventGate

// WithTransactionConnection 业务作用：为原来源的既有事务取得独占SQL执行范围，防止两个参与者同时持有同一受管连接槽。
// 参数说明：
// - ctx：本来源Run传播的原事务预算，不接受普通连接或独占会话作用域。
// - action：同步使用原DBTX的正文，须关闭全部Rows、Stmt并等待子工作和defer，不得保存连接或自行提交回滚。
// 返回：真实槽获取报告与原正文错误；已占用立即拒绝并保留rollback-only，不排队、不取池或新建事务，槽持有直到正文及终态诊断真实结束。
func (s *Source) WithTransactionConnection(ctx context.Context, action func(context.Context, DBTX) error) (ConnectionWaitReport, error) {
	return s.withTransactionConnection(ctx, nil, nil, action)
}

// WithTransactionConnection 业务作用：将原事务连接槽的真实获取终点接入完整等待统计及可选等待日志，再保留独占正文责任。
// 参数说明：
// - ctx：已有原来源事务的总预算。
// - action：同步关闭全部SQL资源并等待子工作的正文，不得把DBTX或Rows、Stmt带出回调。
// 返回：固定TransactionSlot与Direct报告；成功及busy各记录一次实际尝试，缺事务、跨来源或已知跨后端及busy记录同原拒绝计数，业务和日志不计获取耗时，不拥有提交或关闭权。
func (m *ConnectionWaitMonitor) WithTransactionConnection(ctx context.Context, action func(context.Context, DBTX) error) (ConnectionWaitReport, error) {
	if m == nil || m.state == nil {
		return ConnectionWaitReport{}, ErrConnectionWaitObservationInvalid
	}
	state := m.state
	var policy *ConnectionWaitLogPolicy
	if state.log {
		frozen := state.policy
		policy = &frozen
	}
	observer := state.observer
	return state.source.withTransactionConnection(ctx, &observer, policy, action)
}

// withTransactionConnection 业务作用：统一原来源门禁、一次槽获取和真实嵌套责任，失败或异常先保护原事务再观察。
// 参数说明：
// - ctx：原事务context，不重新获取连接或生成期限。
// - observer：可选原来源完整统计，入口冻结后不接受同名替换。
// - policy：可选原来源等待日志，不能在错误统计域上发放许可。
// - action：必须在返回前结束全部SQL与defer的同步正文。
// 返回：原获取报告和原错误；未到槽获取时无等待样本，固定拒绝只记原观察域，panic与Goexit保留原展开及回滚语义。
func (s *Source) withTransactionConnection(ctx context.Context, observer *ConnectionWaitObserver, policy *ConnectionWaitLogPolicy, action func(context.Context, DBTX) error) (report ConnectionWaitReport, err error) {
	if s == nil || s.state == nil {
		observeTransactionConnection(ctx, false, ErrSourceInvalid)
		return report, ErrSourceInvalid
	}
	source := *s
	if ctx == nil {
		observeTransactionConnection(ctx, false, ErrInvalidCall)
		return report, ErrInvalidCall
	}
	var frozenObserver *ConnectionWaitObserver
	var frozenPolicy *ConnectionWaitLogPolicy
	var preflight error
	if observer != nil {
		frozen := *observer
		frozenObserver = &frozen
		preflight = frozen.ValidateSource(&source)
	}
	if policy != nil {
		frozen := *policy
		frozenPolicy = &frozen
		if cause := frozen.ValidateSource(&source); cause != nil {
			preflight = cause
		}
	}
	if action == nil {
		preflight = ErrInvalidCall
	}
	if connection := fromConnection(ctx); connection != nil {
		err = connection.refuse(ErrConnectionInScope)
		observeTransactionConnection(ctx, false, err)
		return report, err
	}
	if session := fromSession(ctx); session != nil {
		err = session.refuse(ErrSessionInScope)
		observeTransactionConnection(ctx, false, err)
		return report, err
	}
	transaction := fromCtx(ctx)
	if transaction == nil {
		if frozenObserver != nil {
			_ = frozenObserver.Reject(&source, ConnectionRejectionTxRequired)
		}
		observeTransactionConnection(ctx, false, ErrNoTx)
		return report, ErrNoTx
	}
	if err := transaction.checkSource(source.state); err != nil {
		if err == ErrSourceMismatch && frozenObserver != nil {
			reason := ConnectionRejectionCrossDatasource
			if transaction.source != nil {
				original, originalKnown := connectionMetricDriver(transaction.source.identity.Driver)
				requested, requestedKnown := connectionMetricDriver(source.state.identity.Driver)
				if originalKnown && requestedKnown && original != requested {
					reason = ConnectionRejectionCrossDriver
				}
			}
			// 原checkSource已撤销提交资格；只凭两端冻结的实际后端分类，不把pq与pgx误认为跨driver。
			_ = frozenObserver.Reject(&source, reason)
		}
		observeTransactionConnection(ctx, false, err)
		return report, err
	}
	err = transaction.runNested(ctx, func(ctx context.Context) (cause error) {
		observed := false
		defer func() {
			if !observed {
				// 观察前先保留失败；输出阻塞或异常不能恢复提交资格，外层嵌套责任仍未归还。
				transaction.refuseConnectionSlot(cause)
				observeTransactionConnection(ctx, false, cause)
			}
		}()
		if preflight != nil {
			return preflight
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		var acquired bool
		if frozenObserver != nil {
			acquired, report, cause = ObserveConnectionWait(ctx, frozenObserver, &source, ConnectionWaitTransactionSlot, ConnectionPurposeDirect, func(context.Context) (bool, ConnectionAcquireOutcome, error) {
				return transaction.tryConnectionSlot()
			})
		} else {
			started := time.Now()
			var outcome ConnectionAcquireOutcome
			acquired, outcome, cause = transaction.tryConnectionSlot()
			report = ConnectionWaitReport{
				Observed: true,
				Source:   source.state.identity,
				Kind:     ConnectionWaitTransactionSlot,
				Purpose:  ConnectionPurposeDirect,
				Outcome:  outcome,
				Duration: time.Since(started),
			}
		}
		if !acquired {
			if cause == ErrTxConnectionBusy && frozenObserver != nil {
				// 先保留原失败再发布拒绝统计，不能因观测成功或失败恢复外层提交资格。
				transaction.refuseConnectionSlot(cause)
				_ = frozenObserver.Reject(&source, ConnectionRejectionTxConnectionBusy)
			}
			return cause
		}
		// 先登记归还再进入日志和正文，异常展开也保留槽直到所有同步责任实际结束。
		defer transaction.releaseConnectionSlot()
		observed = true
		return transaction.useConnectionSlot(ctx, &source, frozenPolicy, report, action)
	})
	return report, err
}

// tryConnectionSlot 业务作用：在原事务控制锁内立即取得唯一连接槽，防止持有者递归等待自己释放。
// 参数说明: 无。
// 返回：成功占用及OK；已封口或已占用返回Other和固定原因，不排队、不执行SQL或日志。
func (s *txState) tryConnectionSlot() (bool, ConnectionAcquireOutcome, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false, ConnectionAcquireOther, ErrTxClosed
	}
	if s.slotHeld {
		return false, ConnectionAcquireOther, ErrTxConnectionBusy
	}
	s.slotHeld = true
	return true, ConnectionAcquireOK, nil
}

// releaseConnectionSlot 业务作用：仅在原占用正文、资源关闭及终态诊断全部结束后允许下一个受管参与者取得连接。
// 参数说明: 无。
// 返回：归还本次唯一槽，不提交事务、不释放Source外层容量或物理连接。
func (s *txState) releaseConnectionSlot() {
	s.mu.Lock()
	s.slotHeld = false
	s.mu.Unlock()
}

// refuseConnectionSlot 业务作用：在槽拒绝或异常诊断前同步撤销原事务提交资格，避免调用方忽略失败后提交部分意图。
// 参数说明：
// - cause：原失败原因，nil代表异常退出。
// 返回：只保留首次失败，不执行原错误方法或I/O。
func (s *txState) refuseConnectionSlot(cause error) {
	if cause == nil {
		cause = ErrInterrupted
	}
	s.mu.Lock()
	if s.cause == nil {
		s.cause = cause
	}
	s.mu.Unlock()
}

// useConnectionSlot 业务作用：在已取得槽内执行原正文，并在内层失败已保护后同步输出终态，保留外层嵌套责任。
// 参数说明：
// - ctx：原事务预算与任务元数据。
// - source：本次固定的原来源。
// - policy：可选原等待日志，仅根据真实获取报告选择输出。
// - report：槽尝试的原完成事实，不含正文、消费者或日志时间。
// - action：同步关闭SQL资源并等待子工作的正文。
// 返回：原正文或等待日志资格错误，异常保持原传播，外层调用负责在本函数真实退出后归还槽。
func (s *txState) useConnectionSlot(ctx context.Context, source *Source, policy *ConnectionWaitLogPolicy, report ConnectionWaitReport, action func(context.Context, DBTX) error) (err error) {
	completed := false
	defer func() {
		if !completed {
			s.refuseConnectionSlot(nil)
		}
		observeTransactionConnection(ctx, completed && err == nil, err)
	}()
	err = s.runNested(ctx, func(ctx context.Context) error {
		if policy != nil {
			decision, err := policy.Decide(source, report.Kind, report.Purpose, report.Outcome, report.Duration)
			if err != nil {
				return err
			}
			if decision.Emit {
				transactionLogger.Log(ctx, decision.Level, "SQL transaction connection slot acquired after delay", "operation", "transaction_slot_wait", "source_generation", report.Source.Generation, "duration_ns", report.Duration.Nanoseconds(), "suppressed", decision.Suppressed)
			}
		}
		// 等待日志或正文退出期间可能失去原预算，交付与后续提交前仍须在同一嵌套责任内保留取消。
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := action(ctx, s.tx); err != nil {
			return err
		}
		return ctx.Err()
	})
	completed = true
	return err
}

// observeTransactionConnection 业务作用：以固定类别记录受管事务连接槽拒绝、异常及恢复，不泄露SQL或任意业务错误。
// 参数说明：
// - ctx：原事务任务元数据，nil用于输入拒绝。
// - completed：原独占正文及同步责任是否完整成功。
// - err：固定哨兵或原错误，只直接比较，不调用Error、Is或Unwrap。
// 返回：正常成功仅在拒绝后记录恢复INFO，取消INFO，资格、busy及期限WARN，正文失败和异常ERROR；五个固定门禁限频。
func observeTransactionConnection(ctx context.Context, completed bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if completed {
		for category := range transactionConnectionFaults {
			if event := transactionConnectionFaults[category].Recovery(); event.Emit {
				transactionLogger.InfoContext(ctx, "SQL transaction connection scope recovered", "operation", "transaction_connection_recovered", "category", category, "suppressed", event.Suppressed)
			}
		}
		return
	}
	category, level, reason := 2, slog.LevelError, "action"
	switch err {
	case ErrSourceInvalid, ErrInvalidCall, ErrNoTx, ErrTxClosed, ErrTxConnectionBusy, ErrConnectionInScope, ErrSessionInScope, ErrSourceMismatch, ErrConnectionWaitObservationInvalid, ErrConnectionWaitLogPolicyInvalid:
		category, level, reason = 0, slog.LevelWarn, "invalid_or_busy"
	case context.Canceled:
		category, level, reason = 1, slog.LevelInfo, "canceled"
	case context.DeadlineExceeded:
		category, level, reason = 3, slog.LevelWarn, "deadline_exceeded"
	case nil:
		category, reason = 4, "abnormal_exit"
	}
	if event := transactionConnectionFaults[category].Failure(); event.Emit {
		transactionLogger.Log(ctx, level, "SQL transaction connection scope declined", "operation", "transaction_connection_rejected", "reason", reason, "suppressed", event.Suppressed)
	}
}
