package natx

import (
	"context"
	"log/slog"
)

// WithObservedConnection 业务作用：在原来源真实取池后同步裁决等待日志，再交付普通连接执行SQL，日志不脱离连接清理责任。
// 参数说明：
// - ctx：取池、等待日志、业务与收尾共用的原预算，不创建后台日志或延长期限。
// - purpose：四个固定用途之一，不从任务、SQL或请求材料推断。
// - policy：必须属于原Source的完整等待政策，公开句柄在宿主context回调之前捕获。
// - action：等待日志退出后同步执行的原普通连接正文，须等待全部SQL及defer完成。
// 返回：原取池报告及普通借用结果；预检或取池失败不调用正文，日志异常仍由原作用域完成真实物理收尾并保持原传播。
func (s *Source) WithObservedConnection(ctx context.Context, purpose ConnectionPurpose, policy *ConnectionWaitLogPolicy, action func(context.Context, *Connection) error) (report ConnectionAcquireReport, err error) {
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
	// 资格错误由原SQL作用域门禁之后处理，不能因政策无效让被忽略的嵌套拒绝重新获得提交权。
	err = source.withConnectionReport(ctx, purpose, &report, nil, preflight, func(ctx context.Context, conn *Connection) error {
		if err := observeConnectionAcquireWait(ctx, &source, &frozen, report); err != nil {
			return err
		}
		return action(ctx, conn)
	})
	return report, err
}

// observeConnectionAcquireWait 业务作用：在调用方已经登记的原连接或事务收尾责任内同步输出成功取池事件，保持同来源跨用途窗口一致。
// 参数说明：
// - ctx：原预算与任务上下文，不延长日志或业务寿命。
// - source：已经冻结并承担当前连接责任的原来源。
// - policy：已经冻结且属于原来源的完整等待政策。
// - report：本次真实SDK取池的固定完成事实，嵌套未取池时不消耗窗口。
// 返回：许可校验失败或成功；许可先于I/O，输出异常沿调用方原收尾栈传播，不退还许可。
func observeConnectionAcquireWait(ctx context.Context, source *Source, policy *ConnectionWaitLogPolicy, report ConnectionAcquireReport) error {
	if !report.Observed {
		return nil
	}
	decision, err := policy.Decide(source, ConnectionWaitAcquire, report.Purpose, report.Outcome, report.Duration)
	if err != nil {
		return err
	}
	if decision.Emit {
		// 调用方已登记清理及回滚责任，日志阻塞或异常不能提前归还来源或跳过原收尾。
		transactionLogger.LogAttrs(ctx, decision.Level, "SQL pooled connection wait exceeded threshold",
			slog.String("operation", "connection_acquire_wait"),
			slog.Uint64("source_generation", source.state.identity.Generation),
			slog.String("purpose", report.Purpose.String()),
			slog.Uint64("duration_ns", uint64(report.Duration)),
			slog.Uint64("threshold_ms", decision.ThresholdMilliseconds),
			slog.Uint64("suppressed", decision.Suppressed),
			slog.Uint64("sequence", decision.Sequence),
		)
	}
	return nil
}
