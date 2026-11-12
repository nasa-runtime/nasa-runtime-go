package natx

import (
	"context"
	"time"
)

type ConnectionAcquireReport struct {
	Observed bool
	Source   SourceIdentity
	Purpose  ConnectionPurpose
	Outcome  ConnectionAcquireOutcome
	Duration time.Duration
}

// WithConnectionWithReport 业务作用：在原普通连接责任内交付真实取池完成事实，使等待日志无需重计SQL或消费者时间。
// 参数说明：
// - ctx：取池及全部业务共用的原预算，不接受既有SQL作用域。
// - purpose：四个固定连接用途之一，不从SQL、任务标识或错误文本推断。
// - action：取得连接且登记原清理证据后同步执行，报告为独立值；必须等待查询、消费者及defer完成。
// 返回：取池报告与原普通借用结果；入口拒绝Observed为false，取池成功不证明后续业务或关闭成功，异常不正常返回报告且保留原清理责任。
func (s *Source) WithConnectionWithReport(ctx context.Context, purpose ConnectionPurpose, action func(context.Context, *Connection, ConnectionAcquireReport) error) (report ConnectionAcquireReport, err error) {
	if action == nil {
		if s == nil || s.state == nil {
			return report, ErrSourceInvalid
		}
		return report, ErrInvalidCall
	}
	err = s.withConnectionReport(ctx, purpose, &report, nil, nil, func(ctx context.Context, conn *Connection) error {
		return action(ctx, conn, report)
	})
	return report, err
}
