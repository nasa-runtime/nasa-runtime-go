package natx

import "context"

// RunWithReport 业务作用：在原来源事务内交付外层真实取池报告，避免把BEGIN、业务、提交或通知时间记为等待。
// 参数说明：
// - ctx：取池、事务与收尾共用的原预算；嵌套调用必须传递原事务context。
// - purpose：四个固定取池用途之一，不代表事务容量排队或既有事务连接槽。
// - action：BEGIN成功后同步执行的事务正文，报告为独立值，须等待全部SQL及defer完成。
// 返回：外层取池报告和原事务结果；同源嵌套不取池且Observed为false，成功取池不证明BEGIN、业务或提交成功，异常沿原栈收尾而不正常返回报告。
func (s *Source) RunWithReport(ctx context.Context, purpose ConnectionPurpose, action func(context.Context, ConnectionAcquireReport) error) (report ConnectionAcquireReport, err error) {
	if action == nil {
		if s == nil || s.state == nil {
			return report, ErrSourceInvalid
		}
		return report, ErrInvalidCall
	}
	err = s.runWithAcquireReport(ctx, purpose, &report, nil, nil, func(ctx context.Context) error {
		return action(ctx, report)
	})
	return report, err
}

// runWithAcquireReport 业务作用：复用原事务控制门禁并固定原来源，让可选报告不改变嵌套、容量或真实收尾责任。
// 参数说明：
// - ctx：原事务传播及总预算。
// - purpose：显式报告的固定用途，旧入口使用Direct，不从SQL或任务推断。
// - report：外层取池事实目标，仅当报告、observer和取池超时通知均停用时不计时。
// - observer：可选原来源的完整等待单元，nil不增加统计责任。
// - preflight：显式观察入口冻结的政策资格失败，在原作用域门禁之后、取池之前处理。
// - action：事务正文或嵌套正文，不拥有提交权。
// 返回：原事务结果；资格拒绝先保留原作用域失败，报告只覆盖实际SDK取池而不创建等待队列。
func (s *Source) runWithAcquireReport(ctx context.Context, purpose ConnectionPurpose, report *ConnectionAcquireReport, observer *connectionWaitObserverState, preflight error, action func(context.Context) error) error {
	if s == nil || s.state == nil {
		return ErrSourceInvalid
	}
	source := s.state
	if ctx == nil || action == nil {
		return ErrInvalidCall
	}
	// 不同后端的原域必须先受保护，不能静默退回独立池或事务。
	if cause := rejectForeignSQLContext(ctx); cause != nil {
		return cause
	}
	if connection := fromConnection(ctx); connection != nil {
		return connection.refuse(ErrConnectionInScope)
	}
	if session := fromSession(ctx); session != nil {
		return session.refuse(ErrSessionInScope)
	}
	if state := fromCtx(ctx); state != nil {
		// 原来源资格先于报告用途校验，错误被忽略时也不能恢复外层提交权。
		if err := state.checkSource(source); err != nil {
			return err
		}
		if preflight != nil {
			// 观察资格不合格也属于原事务中的失败，不能被调用者忽略后保留提交权。
			return state.runNested(ctx, func(context.Context) error {
				return preflight
			})
		}
		if purpose < ConnectionPurposeMapper || purpose > ConnectionPurposeDirect {
			return state.runNested(ctx, func(context.Context) error {
				return ErrInvalidCall
			})
		}
		return state.runNested(ctx, action)
	}
	if preflight != nil {
		return preflight
	}
	if purpose < ConnectionPurposeMapper || purpose > ConnectionPurposeDirect {
		return ErrInvalidCall
	}
	if err := source.acquire(ctx); err != nil {
		return err
	}
	// 名额覆盖取池、事务、真实驱动清理与通知，不因报告已经完成而提前归还。
	defer source.release()
	return runRootWithAcquireReport(ctx, source.db, source, purpose, report, observer, action)
}
