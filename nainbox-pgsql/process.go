package nainbox_pgsql

import (
	"context"
	"errors"
	"sync/atomic"

	core "nasa/nainbox-core"
	"nasa/natx"
)

// Process 业务作用：在独立原来源根事务内执行消息标记与首次业务，只有外层提交确认后才交付可确认输入的结果。
// 参数说明：
// - ctx：完整根事务原预算，拒绝已有SQL作用域，不为业务或收尾刷新期限。
// - inbox：已准备的固定来源store，整轮与Claim共享MaxOperations。
// - consumerName：跨副本和重启稳定的消费命名空间。
// - messageID：来源提供且跨重投不变的消息身份。
// - handle：仅首次消息调用的同步本地业务函数，SQL必须使用本次交付的同源事务context。
// 返回：COMMIT确认才Applied或Duplicate；错误交付零结果并保留原事务与业务证据，不自动重执或确认输入。
func Process[T any](ctx context.Context, inbox *PostgreSQLInbox, consumerName, messageID string, handle func(context.Context) (T, error)) (result core.InboxProcess[T], err error) {
	// 必须拥有根提交裁决；已有事务内的REQUIRED nil不能作为输入ACK证据，拒绝也锁存原作用域失败。
	scopeError := natx.RequireIndependentContext(ctx)
	if inbox == nil || inbox.state == nil {
		if scopeError != nil {
			return result, core.NewInboxStoreError(scopeError)
		}
		return result, core.NewInboxStoreError(ErrInvalid)
	}
	s := inbox.state
	accepted, category := false, 0
	err = natx.ErrInterrupted
	defer func() {
		if accepted {
			defer s.active.Add(-1)
		}
		s.observeProcess(ctx, err, category, result.Kind())
	}()
	if scopeError != nil {
		if scopeError == context.Canceled || scopeError == context.DeadlineExceeded {
			category = 2
		}
		return result, core.NewInboxStoreError(scopeError)
	}
	if handle == nil || core.ValidateKey(consumerName, messageID) != nil || s.source.Identity() != s.identity {
		return result, core.NewInboxStoreError(ErrInvalid)
	}
	if !s.acquire() {
		category = 1
		return result, core.NewInboxStoreError(ErrCapacity)
	}
	accepted = true
	var entered, repeated atomic.Bool
	var duplicate bool
	var value T
	cause := s.source.Run(ctx, func(txCtx context.Context) error {
		if !entered.CompareAndSwap(false, true) {
			// 原来源不得重试业务闭包；即便错误被外部包装吞掉，也不能再次执行业务副作用。
			repeated.Store(true)
			return core.CommitUncertain
		}
		conn, err := s.source.Conn(txCtx)
		if err != nil {
			return err
		}
		claim, err := claimMessage(txCtx, conn, consumerName, messageID)
		if err != nil {
			return err
		}
		if claim == core.Duplicate {
			duplicate = true
			return nil
		}
		value, err = handle(txCtx)
		return err
	})
	if repeated.Load() || !entered.Load() && cause == nil {
		// 缺失或重复执行的来源包装没有交付完整原事务合同，不能凭其nil制造提交确认。
		return result, core.NewInboxStoreError(errors.Join(core.CommitUncertain, cause))
	}
	if cause != nil {
		if failure, ok := cause.(*natx.RunError); ok && failure != nil && failure.Kind == natx.BusinessRollback && failure.CommitOutcome == natx.CommitNotAttempted && failure.RollbackError == nil && ctx.Err() != nil {
			category = 2
		}
		return result, processFailure(cause, entered.Load())
	}
	// 原Source已经等待SQL、COMMIT及驱动和提交后责任真实退出，才允许交付已提交的封闭结果。
	if duplicate {
		return core.NewDuplicateProcess[T](), nil
	}
	return core.NewAppliedProcess(value), nil
}

// processFailure 业务作用：仅按原来源直接交付的结构化事务裁决映射输入责任，不遍历任意业务错误链。
// 参数说明：
// - cause：原Source.Run结果，包含原业务错误时仍保持安全摘要。
// - entered：是否已经接流事务动作，用于未知来源包装结果的保守裁决。
// 返回：确认业务回滚保留原证据；提交拒绝、未知与回滚失败附核心阶段，异常阶段保守要求持续重投。
func processFailure(cause error, entered bool) error {
	phase := core.Infrastructure
	if entered {
		phase = core.CommitUncertain
	}
	if failure, ok := cause.(*natx.RunError); ok && failure != nil {
		switch {
		case failure.CommitOutcome == natx.CommitUnknown:
			phase = core.CommitUncertain
		case failure.CommitOutcome == natx.CommitRejected:
			phase = core.CommitRejected
		case failure.RollbackError != nil || failure.Kind == natx.RollbackFailure:
			phase = core.RollbackFailed
		case failure.Kind == natx.BusinessRollback && failure.CommitOutcome == natx.CommitNotAttempted:
			return core.NewInboxStoreError(cause)
		case failure.Kind == natx.RollbackOnly && failure.CommitOutcome == natx.CommitNotAttempted:
			phase = core.RollbackOnly
		case failure.Kind == natx.InfrastructureFailure && failure.CommitOutcome == natx.CommitNotAttempted:
			phase = core.Infrastructure
		default:
			phase = core.CommitUncertain
		}
	}
	return core.NewInboxStoreError(errors.Join(phase, cause))
}

// observeProcess 业务作用：在整轮真实责任尚未归还时记录已确认提交、有限失败及恢复，不展开业务值或错误。
// 参数说明：
// - ctx：原处理context，保留显式任务标识。
// - cause：原处理结果，只检查是否为空，不调用其任何方法。
// - category：固定基础设施、容量或明确未提交的取消类别。
// - kind：COMMIT已确认后才提供的Applied或Duplicate。
// 返回：已提交完成INFO、容量WARN、确认回滚的取消INFO、未知及其它失败ERROR，恢复保留抑制数。
func (s *inboxState) observeProcess(ctx context.Context, cause error, category int, kind core.ProcessKind) {
	if cause == nil {
		for i := range s.processFaults {
			if event := s.processFaults[i].Recovery(); event.Emit {
				inboxLogger.InfoContext(ctx, "PostgreSQL inbox process recovered", "operation", "process_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		inboxLogger.InfoContext(ctx, "PostgreSQL inbox transaction committed", "operation", "process_complete", "duplicate", kind == core.ProcessDuplicate)
		return
	}
	if event := s.processFaults[category].Failure(); event.Emit {
		switch category {
		case 1:
			inboxLogger.WarnContext(ctx, "PostgreSQL inbox process capacity declined", "operation", "process_reject", "category", category, "suppressed", event.Suppressed)
		case 2:
			inboxLogger.InfoContext(ctx, "PostgreSQL inbox process canceled", "operation", "process_reject", "category", category, "suppressed", event.Suppressed)
		default:
			inboxLogger.ErrorContext(ctx, "PostgreSQL inbox process unconfirmed", "operation", "process_reject", "category", category, "suppressed", event.Suppressed)
		}
	}
}
