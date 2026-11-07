package napp

import (
	"context"
	"log/slog"

	"nasa/nalog"
)

var signalPlanFault nalog.EventGate

// observeSignalPlan 业务作用：有限记录信号控制面构造的拒绝与恢复，不输出操作系统对象或任意错误正文。
// 参数说明：
// - err：构造结果，只按封闭错误值分类。
// 返回：取消INFO、唯一owner争用WARN、其它失败ERROR，恢复INFO；不接管日志系统。
func observeSignalPlan(err error) {
	if err != nil {
		if decision := signalPlanFault.Failure(); decision.Emit {
			level := slog.LevelError
			if err == context.Canceled {
				level = slog.LevelInfo
			} else if err == ErrSignalBrokerBusy || err == context.DeadlineExceeded {
				level = slog.LevelWarn
			}
			applicationLogger.Log(context.Background(), level, "signal control rejected", "operation", "signals_plan_reject", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := signalPlanFault.Recovery(); decision.Emit {
		applicationLogger.Info("signal control recovered", "operation", "signals_plan_recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observeSignalCall 业务作用：按固定调用入口限频报告接收和等待的拒绝，不按信号次数或调用方身份创建状态。
// 参数说明：
// - broker：固定控制面身份及有界门禁。
// - operation：Next或Wait的内部入口序号。
// - err：等待或固定控制面错误，不检查原始错误正文。
// 返回：取消INFO、期限/停止/争用WARN、控制异常ERROR，恢复INFO，锁外输出。
func observeSignalCall(broker *SignalBroker, operation int, err error) {
	if err != nil {
		if decision := broker.faults[operation].Failure(); decision.Emit {
			level, reason := slog.LevelWarn, "rejected"
			if err == context.Canceled {
				level, reason = slog.LevelInfo, "canceled"
			} else if err == ErrSignalObserver {
				level, reason = slog.LevelError, "failed"
			} else if err == context.DeadlineExceeded {
				reason = "deadline_exceeded"
			}
			applicationLogger.Log(context.Background(), level, "signal control call rejected", "operation", "signals_call_reject", "signal_owner_id", broker.id, "phase", operation, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := broker.faults[operation].Recovery(); decision.Emit {
		applicationLogger.Info("signal control call recovered", "operation", "signals_call_recovered", "signal_owner_id", broker.id, "phase", operation, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
