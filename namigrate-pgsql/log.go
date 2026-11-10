package namigrate_pgsql

import (
	"context"

	"nasa/nalog"
	core "nasa/namigrate-core"
)

var gateLogger = nalog.For("namigrate-pgsql")
var prepareFaults [2]nalog.EventGate

// observePreparation 业务作用：有界观察门禁声明拒绝及恢复，不泄露候选、数据源或原失败材料。
// 参数说明：
// - ctx：原任务日志元数据，不提供数据库权限。
// - success：准备声明是否已通过。
// 返回：固定来源拒绝WARN、取消及恢复INFO，正常准备由构造者单独记录。
func observePreparation(ctx context.Context, success bool) {
	if success {
		for i := range prepareFaults {
			if event := prepareFaults[i].Recovery(); event.Emit {
				gateLogger.InfoContext(ctx, "PostgreSQL migration gate preparation recovered", "operation", "prepare_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
	} else if ctx != nil && ctx.Err() != nil {
		if event := prepareFaults[1].Failure(); event.Emit {
			gateLogger.InfoContext(ctx, "PostgreSQL migration gate preparation canceled", "operation", "prepare_canceled", "suppressed", event.Suppressed)
		}
	} else if event := prepareFaults[0].Failure(); event.Emit {
		gateLogger.WarnContext(ctx, "PostgreSQL migration gate declaration rejected", "operation", "prepare_rejected", "suppressed", event.Suppressed)
	}
}

// observe 业务作用：在真实执行位内记录迁移门禁完成、显式停用和固定类别拒绝，不代替业务准入。
// 参数说明：
// - ctx：原context任务日志元数据。
// - cause：只判断空值及本包明确构造的迁移类别，不展开错误链。
// - category：失败、并发拒绝或原预算取消的封闭分类。
// - report：只读、显式停用或已确认应用下界，后续失败不能倒扣此前提交。
// 返回：完成及恢复INFO、并发WARN、取消INFO、未确认ERROR，日志退出前保留执行位。
func (s *pgsqlGateState) observe(ctx context.Context, cause error, category int, report core.MigrationReport) {
	if cause == nil {
		for i := range s.faults {
			if event := s.faults[i].Recovery(); event.Emit {
				gateLogger.InfoContext(ctx, "PostgreSQL migration gate recovered", "operation", "recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		if report.Mode == core.Disabled {
			gateLogger.InfoContext(ctx, "PostgreSQL migration validation disabled", "operation", "disabled", "embedded", report.Embedded)
		} else if report.Mode == core.Apply {
			gateLogger.InfoContext(ctx, "PostgreSQL migrations applied", "operation", "applied", "embedded", report.Embedded, "confirmed_applied", report.Applied)
		} else {
			gateLogger.InfoContext(ctx, "PostgreSQL migration history validated", "operation", "validated", "embedded", report.Embedded)
		}
		return
	}
	if event := s.faults[category].Failure(); event.Emit {
		switch category {
		case 1:
			gateLogger.WarnContext(ctx, "PostgreSQL migration gate capacity unavailable", "operation", "busy", "suppressed", event.Suppressed)
		case 3:
			gateLogger.WarnContext(ctx, "PostgreSQL migration lock wait expired", "operation", "lock_timeout", "suppressed", event.Suppressed)
		case 4:
			gateLogger.ErrorContext(ctx, "PostgreSQL nontransactional migration state unconfirmed", "operation", "nontransactional_timeout", "confirmed_applied", report.Applied, "suppressed", event.Suppressed)
		case 2:
			gateLogger.InfoContext(ctx, "PostgreSQL migration gate canceled", "operation", "canceled", "confirmed_applied", report.Applied, "suppressed", event.Suppressed)
		default:
			gateLogger.ErrorContext(ctx, "PostgreSQL migration gate rejected", "operation", "rejected", "confirmed_applied", report.Applied, "suppressed", event.Suppressed)
		}
	}
}
