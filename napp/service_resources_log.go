package napp

import (
	"context"
	"log/slog"
)

// observeServiceResource 业务作用：有限报告业务资源登记拒绝与恢复，不读取名称、值或任意错误正文。
// 参数说明：
// - err：登记的固定分类结果。
// 返回：容量、失权或期限WARN，取消INFO，无效和重复ERROR；成功登记可报告一次抑制恢复。
func observeServiceResource(err error) {
	if err == nil {
		if decision := serviceResourceFault.Recovery(); decision.Emit {
			applicationLogger.Info("service resource registration recovered", "operation", "service_resource_recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	level, reason := slog.LevelError, "invalid"
	switch err {
	case ErrServiceHookClosed:
		level, reason = slog.LevelWarn, "registration_closed"
	case ErrResourceCapacity:
		level, reason = slog.LevelWarn, "capacity"
	case ErrResourceExists:
		reason = "duplicate"
	case context.Canceled:
		level, reason = slog.LevelInfo, "canceled"
	case context.DeadlineExceeded:
		level, reason = slog.LevelWarn, "deadline_exceeded"
	}
	if decision := serviceResourceFault.Failure(); decision.Emit {
		applicationLogger.Log(context.Background(), level, "service resource registration declined", "operation", "service_resource_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observeServiceResourceCleanup 业务作用：关联业务资源的失败重试与真实完成，成功关闭事实不受观察异常影响。
// 参数说明：
// - ownerID：原应用的固定身份。
// - resource：当前资源的有界诊断门禁及固定编号。
// - err：实际关闭结果，不展开外部错误或panic材料。
// 返回：失败有限输出，完成及恢复INFO；同步输出结束前仍保留当前关闭责任。
func observeServiceResourceCleanup(ownerID uint64, resource *serviceResourceCleanup, err error) {
	if err == nil {
		decision := resource.fault.Recovery()
		applicationLogger.Info("service resource cleanup completed", "operation", "service_resource_complete", "owner_id", ownerID, "resource_id", resource.id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		return
	}
	level, reason := slog.LevelError, "failed"
	switch err {
	case context.Canceled:
		level, reason = slog.LevelInfo, "canceled"
	case context.DeadlineExceeded:
		level, reason = slog.LevelWarn, "deadline_exceeded"
	case ErrServiceResourcePanic:
		reason = "panicked"
	case ErrServiceResourceExit:
		reason = "exited"
	}
	if decision := resource.fault.Failure(); decision.Emit {
		applicationLogger.Log(context.Background(), level, "service resource cleanup failed", "operation", "service_resource_failed", "owner_id", ownerID, "resource_id", resource.id, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
