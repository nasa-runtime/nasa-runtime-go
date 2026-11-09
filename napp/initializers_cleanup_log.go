package napp

import (
	"context"
	"log/slog"

	"nasa/nalog"
)

var initializerCleanupRegistrationFault nalog.EventGate

// observeInitializerCleanupRegistration 业务作用：有限报告清理登记拒绝及恢复，不按任意动作名创建诊断状态。
// 参数说明：
// - err：当前登记结果，不展开原始参数或错误正文。
// 返回：无效声明ERROR、失去阶段或期限WARN、取消INFO；成功登记可输出一次带抑制数的恢复。
func observeInitializerCleanupRegistration(err error) {
	if err == nil {
		if decision := initializerCleanupRegistrationFault.Recovery(); decision.Emit {
			applicationLogger.Info("initializer cleanup registration recovered", "operation", "initializer_cleanup_recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	level, reason := slog.LevelError, "invalid"
	if err == ErrInitializerStage {
		level, reason = slog.LevelWarn, "stage_closed"
	} else if err == ErrInitializerCleanupCapacity {
		level, reason = slog.LevelWarn, "capacity"
	} else if err == context.DeadlineExceeded {
		level, reason = slog.LevelWarn, "deadline_exceeded"
	} else if err == context.Canceled {
		level, reason = slog.LevelInfo, "canceled"
	}
	if decision := initializerCleanupRegistrationFault.Failure(); decision.Emit {
		applicationLogger.Log(context.Background(), level, "initializer cleanup registration declined", "operation", "initializer_cleanup_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observeInitializerCleanup 业务作用：把独立清理的失败重试与真实完成关联到固定责任，不暴露业务名称或异常正文。
// 参数说明：
// - ownerID：原应用身份。
// - id：全局登记位置决定的清理身份。
// - cleanup：当前动作及独立有界诊断门禁。
// - err：已经结束的真实尝试结果，成功事实已保存。
// 返回：失败有限输出、成功及恢复INFO；同步输出结束前所属初始化组件仍不能完成关闭。
func observeInitializerCleanup(ownerID uint64, id int, cleanup *initializerCleanup, err error) {
	if err == nil {
		decision := cleanup.fault.Recovery()
		applicationLogger.Info("initializer cleanup completed", "operation", "initializer_cleanup_complete", "owner_id", ownerID, "initializer_id", cleanup.initializerID+1, "cleanup_id", id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		return
	}
	level, reason := slog.LevelError, "failed"
	switch err {
	case context.Canceled:
		level, reason = slog.LevelInfo, "canceled"
	case context.DeadlineExceeded:
		level, reason = slog.LevelWarn, "deadline_exceeded"
	case ErrInitializerCleanupPanic:
		reason = "panicked"
	case ErrInitializerCleanupExit:
		reason = "exited"
	}
	if decision := cleanup.fault.Failure(); decision.Emit {
		applicationLogger.Log(context.Background(), level, "initializer cleanup failed", "operation", "initializer_cleanup_failed", "owner_id", ownerID, "initializer_id", cleanup.initializerID+1, "cleanup_id", id, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
