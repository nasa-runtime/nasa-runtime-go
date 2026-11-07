package napp

import (
	"context"
	"log/slog"

	"nasa/nalog"
)

var serviceCallFaults [4][4]nalog.EventGate

// observeServiceCall 业务作用：以固定入口和类别限频记录Service运行拒绝与恢复，不输出原始错误或资源身份。
// 参数说明：
// - operation：构造、运行、等待或停止的固定入口序号。
// - err：仅按固定值分类，不调用用户Error或Is方法。
// 返回：明确取消INFO、期限及未就绪WARN、其它失败ERROR，恢复INFO；不创建动态日志键。
func observeServiceCall(operation int, err error) {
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
		if decision := serviceCallFaults[operation][category].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "service runner call rejected", "operation", "service_call_reject", "phase", operation, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for category := range serviceCallFaults[operation] {
		if decision := serviceCallFaults[operation][category].Recovery(); decision.Emit {
			applicationLogger.Info("service runner call recovered", "operation", "service_call_recovered", "phase", operation, "category", category, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}
