package nainbox_pgsql

import (
	"context"

	core "nasa/nainbox-core"
)

// observeRetention 业务作用：在原轮次额度内记录有限拒绝、争锁、预算和失败，并观察真实删除完成及恢复。
// 参数说明：
// - ctx：原业务日志任务元数据，不扩大执行权限或预算。
// - cause：只检查是否为空的原裁决，不格式化任意错误。
// - category：封闭执行失败、并发拒绝或执行前取消类别。
// - report：已经确认的账目及竞争、预算事实，不含消息身份。
// 返回：正常完成和恢复INFO、竞争与预算WARN、未确认ERROR；日志实际结束前不归还轮次额度。
func (s *inboxRetentionState) observeRetention(ctx context.Context, cause error, category int, report core.InboxRetentionRoundReport) {
	if cause == nil {
		if report.ClaimContended {
			category = 3
		} else if report.BudgetExhausted {
			category = 4
		} else {
			for i := range s.faults {
				if event := s.faults[i].Recovery(); event.Emit {
					inboxLogger.InfoContext(ctx, "PostgreSQL inbox retention recovered", "operation", "retention_recovered", "category", i, "suppressed", event.Suppressed)
				}
			}
			inboxLogger.InfoContext(ctx, "PostgreSQL inbox retention completed", "operation", "retention_complete", "deleted", report.Deleted, "oldest_observed", report.OldestCandidateAgeMS != nil)
			return
		}
	}
	if event := s.faults[category].Failure(); event.Emit {
		switch category {
		case 1, 3, 4:
			inboxLogger.WarnContext(ctx, "PostgreSQL inbox retention deferred", "operation", "retention_deferred", "category", category, "deleted", report.Deleted, "suppressed", event.Suppressed)
		case 2:
			inboxLogger.InfoContext(ctx, "PostgreSQL inbox retention canceled before execution", "operation", "retention_canceled", "category", category, "suppressed", event.Suppressed)
		default:
			inboxLogger.ErrorContext(ctx, "PostgreSQL inbox retention unconfirmed", "operation", "retention_unconfirmed", "category", category, "deleted", report.Deleted, "budget_exhausted", report.BudgetExhausted, "suppressed", event.Suppressed)
		}
	}
}
