package napp

import (
	"context"
	"log/slog"

	"nasa/nalog"
)

var batchCallFaults [4][4]nalog.EventGate

// observeBatchCall 业务作用：以固定入口门禁报告Batch拒绝和恢复，错误、资源名及闭包不进入日志。
// 参数说明：
// - operation：构造、运行、等待、停止四种内部固定入口序号。
// - err：仅判断是否失败，不调用用户Error或Is方法。
// 返回：明确取消INFO、期限和未就绪WARN、其它失败ERROR，恢复INFO；重复失败由有限门禁合并。
func observeBatchCall(operation int, err error) {
	if err != nil {
		category, reason, level := 3, "failed", slog.LevelError
		switch err {
		case context.Canceled:
			category, reason, level = 0, "canceled", slog.LevelInfo
		case context.DeadlineExceeded:
			category, reason, level = 1, "deadline_exceeded", slog.LevelWarn
		case ErrNotReady, ErrStarted:
			category, reason, level = 2, "not_ready", slog.LevelWarn
		}
		if decision := batchCallFaults[operation][category].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "batch call rejected", "operation", "batch_call_reject", "phase", operation, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for category := range batchCallFaults[operation] {
		if decision := batchCallFaults[operation][category].Recovery(); decision.Emit {
			applicationLogger.Info("batch call recovered", "operation", "batch_call_recovered", "phase", operation, "category", category, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}
