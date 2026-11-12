package natx

import "context"

// RunObserved 业务作用：在外层原事务已经登记回滚责任后同步输出真实取池等待事件，再执行事务正文。
// 参数说明：
// - ctx：取池、事务、日志及收尾共用的原预算，嵌套必须传递原事务context。
// - purpose：四个固定取池用途之一，不代表事务容量或连接槽排队。
// - policy：属于原Source的完整等待政策，在宿主context回调之前捕获。
// - action：等待日志退出后执行的原事务正文，须等待全部SQL及defer完成。
// 返回：原取池报告与原事务结果；无效政策在实际取池之前拒绝，嵌套不产生取池事件，日志异常沿原事务回滚及清理路径传播。
func (s *Source) RunObserved(ctx context.Context, purpose ConnectionPurpose, policy *ConnectionWaitLogPolicy, action func(context.Context) error) (report ConnectionAcquireReport, err error) {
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
	// 原SQL作用域门禁先保留拒绝，随后才处理政策资格，防止观察入口绕过原提交保护。
	err = source.runWithAcquireReport(ctx, purpose, &report, nil, preflight, func(ctx context.Context) error {
		if err := observeConnectionAcquireWait(ctx, &source, &frozen, report); err != nil {
			return err
		}
		return action(ctx)
	})
	return report, err
}
