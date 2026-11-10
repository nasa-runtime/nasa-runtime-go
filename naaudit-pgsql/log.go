package naaudit_pgsql

import (
	"context"

	"nasa/nalog"
)

var auditLogger = nalog.For("naaudit-pgsql")
var preparationFaults [2]nalog.EventGate

// observePreparation 业务作用：记录写入端配置拒绝、取消和恢复，避免输出writer或审计材料。
// 参数说明：
// - ctx：原准备任务元数据，仅用于日志关联。
// - category：0表示非法声明，1表示已知准备取消，负值表示准备通过。
// 返回：非法声明有限ERROR，准备取消有限INFO，有效准备记录恢复；不持运行控制锁。
func observePreparation(ctx context.Context, category int) {
	if category < 0 {
		for i := range preparationFaults {
			if event := preparationFaults[i].Recovery(); event.Emit {
				auditLogger.InfoContext(ctx, "PostgreSQL audit preparation recovered", "operation", "writer_prepare_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		return
	}
	if event := preparationFaults[category].Failure(); event.Emit {
		if category == 1 {
			auditLogger.InfoContext(ctx, "PostgreSQL audit preparation canceled", "operation", "writer_prepare_canceled", "suppressed", event.Suppressed)
		} else {
			auditLogger.ErrorContext(ctx, "PostgreSQL audit configuration declined", "operation", "writer_prepare_reject", "suppressed", event.Suppressed)
		}
	}
}

// observe 业务作用：在真实调用额度内观察事务内完成、固定拒绝和后续恢复，不将事务内nil提升为外层提交。
// 参数说明：
// - ctx：原业务任务元数据，不扩大执行权限。
// - cause：只检查是否为空的原裁决，不调用任意错误方法。
// - category：封闭的执行未确认、容量拒绝或追加前取消类别。
// 返回：事务内完成及恢复INFO，容量WARN，追加前取消INFO，未确认ERROR；最终日志实际退出后才归还额度。
func (s *auditState) observe(ctx context.Context, cause error, category int) {
	if cause == nil {
		for i := range s.faults {
			if event := s.faults[i].Recovery(); event.Emit {
				auditLogger.InfoContext(ctx, "PostgreSQL transactional audit append recovered", "operation", "record_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		auditLogger.InfoContext(ctx, "PostgreSQL audit appended to business transaction", "operation", "record_complete")
		return
	}
	if event := s.faults[category].Failure(); event.Emit {
		switch category {
		case 1:
			auditLogger.WarnContext(ctx, "PostgreSQL audit capacity declined", "operation", "record_reject", "category", category, "suppressed", event.Suppressed)
		case 2:
			auditLogger.InfoContext(ctx, "PostgreSQL audit canceled before transactional append", "operation", "record_reject", "category", category, "suppressed", event.Suppressed)
		default:
			auditLogger.ErrorContext(ctx, "PostgreSQL transactional audit append unconfirmed", "operation", "record_reject", "category", category, "suppressed", event.Suppressed)
		}
	}
}
