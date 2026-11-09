package napp

import (
	"context"
	"log/slog"
)

// observeInitializerResource 业务作用：按固定来源有限报告初始化资源拒绝和恢复，不保留任意类型名或资源名。
// 参数说明：
// - err：登记或查找结果，不展开业务错误正文。
// 返回：无效声明及依赖失败ERROR、容量和阶段拒绝WARN、取消INFO；健康操作报告已抑制数量。
func observeInitializerResource(err error) {
	if err == nil {
		if decision := initializerResourceFault.Recovery(); decision.Emit {
			applicationLogger.Info("initializer resource operation recovered", "operation", "initializer_resource_recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	level, reason := slog.LevelError, "invalid"
	switch err {
	case ErrInitializerStage:
		level, reason = slog.LevelWarn, "stage_closed"
	case ErrResourceCapacity, ErrInitializerCleanupCapacity:
		level, reason = slog.LevelWarn, "capacity"
	case ErrResourceExists:
		reason = "duplicate"
	case ErrResourceDependency:
		reason = "dependency_undeclared"
	case ErrResourceMissing:
		reason = "missing"
	case ErrResourceType:
		reason = "type_mismatch"
	case context.DeadlineExceeded:
		level, reason = slog.LevelWarn, "deadline_exceeded"
	case context.Canceled:
		level, reason = slog.LevelInfo, "canceled"
	}
	if decision := initializerResourceFault.Failure(); decision.Emit {
		applicationLogger.Log(context.Background(), level, "initializer resource operation declined", "operation", "initializer_resource_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
