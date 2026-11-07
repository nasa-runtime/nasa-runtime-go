package napp

import (
	"context"
	"log/slog"

	"nasa/nalog"
)

var initializerTaskFaults [5]nalog.EventGate

// observeInitializerTaskRegistration 业务作用：用固定类别限制暂存拒绝日志，不按名称或过期阶段建立历史索引。
// 参数说明：
// - err：登记结果，只裁决固定错误，不能读取用户错误正文。
// 返回：阶段关闭或期限WARN，非法模式/声明ERROR，正常取消INFO；成功恢复此前固定类别。
func observeInitializerTaskRegistration(err error) {
	if err != nil {
		category, level := 0, slog.LevelError
		switch err {
		case ErrInitializerMode:
			category = 1
		case ErrInitializerStage:
			category, level = 2, slog.LevelWarn
		case context.Canceled:
			category, level = 3, slog.LevelInfo
		case context.DeadlineExceeded:
			category, level = 4, slog.LevelWarn
		}
		if decision := initializerTaskFaults[category].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "initializer task registration rejected", "operation", "initializer_task_reject", "category", category, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for category := range initializerTaskFaults {
		if decision := initializerTaskFaults[category].Recovery(); decision.Emit {
			applicationLogger.Info("initializer task registration recovered", "operation", "initializer_task_recovered", "category", category, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}

// observeInitializerTaskFactory 业务作用：记录最多256项任务的单次构造结局，正文执行仍等待共同许可。
// 参数说明：
// - ownerID：原任务组进程内身份。
// - index：静态与Hosted任务合并后的固定序号。
// - err：工厂结果，原业务错误仅保留报告，不读取或输出正文。
// 返回：成功INFO，明确取消INFO，期限WARN，其它失败ERROR，输出期间继续保留启动责任。
func observeInitializerTaskFactory(ownerID uint64, index int, err error) {
	level, reason := slog.LevelInfo, "completed"
	if err != nil {
		level, reason = slog.LevelError, "failed"
		if err == context.Canceled {
			level, reason = slog.LevelInfo, "canceled"
		} else if err == context.DeadlineExceeded {
			level, reason = slog.LevelWarn, "deadline_exceeded"
		} else if err == ErrTaskFactoryPanic {
			reason = "panicked"
		}
	}
	applicationLogger.Log(context.Background(), level, "initializer task factory completed", "operation", "initializer_task_factory", "task_owner_id", ownerID, "task_id", index+1, "reason", reason)
}

var initializerReadinessFaults [5]nalog.EventGate

// observeInitializerReadinessRegistration 业务作用：用固定类别限制就绪登记拒绝日志，不按名称或过期阶段建立历史索引。
// 参数说明：
// - err：登记结果，只裁决固定错误，不能读取用户错误正文。
// 返回：阶段关闭或期限WARN，非法模式/声明ERROR，正常取消INFO；成功恢复此前固定类别。
func observeInitializerReadinessRegistration(err error) {
	if err != nil {
		category, level := 0, slog.LevelError
		switch err {
		case ErrInitializerMode:
			category = 1
		case ErrInitializerStage:
			category, level = 2, slog.LevelWarn
		case context.Canceled:
			category, level = 3, slog.LevelInfo
		case context.DeadlineExceeded:
			category, level = 4, slog.LevelWarn
		}
		if decision := initializerReadinessFaults[category].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "initializer readiness registration rejected", "operation", "initializer_readiness_reject", "category", category, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for category := range initializerReadinessFaults {
		if decision := initializerReadinessFaults[category].Recovery(); decision.Emit {
			applicationLogger.Info("initializer readiness registration recovered", "operation", "initializer_readiness_recovered", "category", category, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}
