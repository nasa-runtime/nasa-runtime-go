package napp

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
)

var taskPlanFault nalog.EventGate
var taskWaitFaults [4]nalog.EventGate

// observeTaskPlan 业务作用：以固定门禁记录静态任务计划拒绝及恢复，不输出任务名称或闭包。
// 参数说明：
// - count：输入任务数量，不授予超额计划执行权。
// - err：计划构造结果，不读取错误正文。
// 返回：非法计划ERROR，恢复及构造完成INFO；不执行任务或取得资源。
func observeTaskPlan(count int, err error) {
	if err != nil {
		if decision := taskPlanFault.Failure(); decision.Emit {
			applicationLogger.Error("service task plan rejected", "operation", "service_tasks_plan_reject", "tasks", count, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := taskPlanFault.Recovery(); decision.Emit {
		applicationLogger.Info("service task plan recovered", "operation", "service_tasks_plan_recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	applicationLogger.Info("service task plan prepared", "operation", "service_tasks_plan_complete", "tasks", count)
}

// observeTaskWait 业务作用：有限报告任务组等待拒绝与恢复，不展开原始任务错误。
// 参数说明：
// - err：等待或真实任务结局，仅参与固定分类。
// 返回：取消INFO、期限与尚未启动WARN，其它失败ERROR，恢复INFO。
func observeTaskWait(err error) {
	if err != nil {
		index, reason, level := 3, "failed", slog.LevelError
		switch {
		case errors.Is(err, ErrCriticalTaskExit), errors.Is(err, ErrManagedTaskPanic), errors.Is(err, ErrManagedTaskExit), errors.Is(err, ErrTaskObservation):
			index, reason = 3, "failed"
		case errors.Is(err, context.Canceled):
			index, reason, level = 0, "canceled", slog.LevelInfo
		case errors.Is(err, context.DeadlineExceeded):
			index, reason, level = 1, "deadline_exceeded", slog.LevelWarn
		case errors.Is(err, ErrNotReady):
			index, reason, level = 2, "not_ready", slog.LevelWarn
		}
		if decision := taskWaitFaults[index].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "service task wait rejected", "operation", "service_tasks_wait_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range taskWaitFaults {
		if decision := taskWaitFaults[index].Recovery(); decision.Emit {
			applicationLogger.Info("service task wait recovered", "operation", "service_tasks_wait_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}
