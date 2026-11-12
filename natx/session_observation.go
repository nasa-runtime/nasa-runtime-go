package natx

import "context"

// WithObservedSession 业务作用：在独占会话退役证据及作用域就绪后输出真实取池等待事件，再执行会话业务。
// 参数说明：
// - ctx：取池、会话、日志及退役共用的原预算，不接受其它SQL作用域。
// - purpose：四个固定取池用途之一，不代表会话容量或业务锁等待。
// - policy：属于原Source的完整等待政策，在宿主context回调之前捕获。
// - action：日志退出后同步执行的会话正文，必须等待全部SQL及defer完成。
// 返回：原取池报告与原会话结果；无效政策在实际取池前拒绝，日志阻塞或异常仍由原会话承担物理退役与首次关闭证据。
func (s *Source) WithObservedSession(ctx context.Context, purpose ConnectionPurpose, policy *ConnectionWaitLogPolicy, action func(context.Context, *Session) error) (report ConnectionAcquireReport, err error) {
	if s == nil || s.state == nil {
		return report, ErrSourceInvalid
	}
	source := *s
	var frozen ConnectionWaitLogPolicy
	if policy != nil {
		frozen = *policy
	}
	preflight := frozen.ValidateSource(&source)
	if action == nil {
		return report, ErrInvalidCall
	}
	// 原作用域门禁先保护已有SQL责任，随后才能在取池前拒绝政策资格。
	err = source.withSessionReport(ctx, purpose, &report, nil, preflight, func(ctx context.Context, session *Session) error {
		if err := observeConnectionAcquireWait(ctx, &source, &frozen, report); err != nil {
			return err
		}
		return action(ctx, session)
	})
	return report, err
}
