package napp

import (
	"context"
	"log/slog"

	"nasa/nalog"
)

var shutdownTaskPlanFault nalog.EventGate

// observeShutdownTaskPlan 业务作用：有限报告业务停机计划拒绝与恢复，不按任务名累积历史状态。
// 参数说明：
// - err：声明或容量的固定检查结果，不展开输入内容。
// 返回：拒绝ERROR、恢复INFO；所有事件在控制锁之外输出。
func observeShutdownTaskPlan(err error) {
	if err != nil {
		if decision := shutdownTaskPlanFault.Failure(); decision.Emit {
			applicationLogger.Error("graceful shutdown plan rejected", "operation", "shutdown_tasks_reject", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := shutdownTaskPlanFault.Recovery(); decision.Emit {
		applicationLogger.Info("graceful shutdown plan recovered", "operation", "shutdown_tasks_recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observeShutdownTask 业务作用：记录固定动作的一次业务结局，日志本身仍属于该动作真实责任。
// 参数说明：
// - ownerID：进程内停机组身份。
// - taskID：本组内固定登记身份，优先级排序不改变该身份。
// - outcome：封闭业务分类，不接受原始错误或任意名称。
// 返回：成功INFO、期限WARN、业务或异常退出ERROR，不重复执行或改写首因。
func observeShutdownTask(ownerID uint64, taskID uint64, outcome ShutdownTaskOutcome) {
	level := slog.LevelInfo
	if outcome == ShutdownTaskTimedOut {
		level = slog.LevelWarn
	} else if outcome != ShutdownTaskCompleted {
		level = slog.LevelError
	}
	applicationLogger.Log(context.Background(), level, "graceful shutdown task completed", "operation", "shutdown_task_complete", "shutdown_owner_id", ownerID, "task_id", taskID, "outcome", string(outcome))
}

// observeShutdownTasksPending 业务作用：明确报告未开始项的跳过或放弃，不能把数量归入已尝试成功。
// 参数说明：
// - ownerID：原停机组身份。
// - outcome：Skipped或Abandoned固定分类。
// - count：此次从未开始变为终态的有界数量。
// 返回：准备未进入INFO、预算或观察中断WARN，输出结束前组仍不能声明完成。
func observeShutdownTasksPending(ownerID uint64, outcome ShutdownTaskOutcome, count int) {
	level := slog.LevelInfo
	if outcome == ShutdownTaskAbandoned {
		level = slog.LevelWarn
	}
	applicationLogger.Log(context.Background(), level, "graceful shutdown tasks not started", "operation", "shutdown_tasks_pending", "shutdown_owner_id", ownerID, "outcome", string(outcome), "tasks", count)
}
