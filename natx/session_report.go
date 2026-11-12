package natx

import "context"

// WithSessionWithReport 业务作用：在独占会话的原物理退役责任内交付真实取池报告，避免将会话锁、SQL及关闭时间算为等待。
// 参数说明：
// - ctx：取池、全部会话动作与收尾共用的原预算，不接受其它SQL作用域。
// - purpose：四个固定连接用途之一，由宿主显式声明。
// - action：原清理证据及会话作用域就绪后同步执行，报告为独立值，须等待全部动作与defer完成。
// 返回：原取池报告及会话结果；预检拒绝Observed为false，取池成功不证明后续动作或物理关闭成功，异常沿原栈保留清理责任且不正常返回报告。
func (s *Source) WithSessionWithReport(ctx context.Context, purpose ConnectionPurpose, action func(context.Context, *Session, ConnectionAcquireReport) error) (report ConnectionAcquireReport, err error) {
	if action == nil {
		if s == nil || s.state == nil {
			return report, ErrSourceInvalid
		}
		return report, ErrInvalidCall
	}
	err = s.withSessionReport(ctx, purpose, &report, nil, nil, func(ctx context.Context, session *Session) error {
		return action(ctx, session, report)
	})
	return report, err
}
