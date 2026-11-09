package nabudget

import (
	"context"
	"log/slog"

	"nasa/nalog"
)

var requestBudgetFaults [3]nalog.EventGate
var invalidRequestContext = canceledRequestContext()

// canceledRequestContext 业务作用：为无效预算创建唯一永久失权的context，禁止零值意外取得背景执行资格。
// 参数说明: 无。
// 返回：已经取消、无计时器的固定context，不包含任何上游值。
func canceledRequestContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

// observeRequestBudget 业务作用：按固定三类来源有限报告请求预算拒绝，避免按任意请求身份建立全局状态。
// 参数说明：
// - ownerID：已构造预算的进程内身份，构造前或空预算为零。
// - err：有效构造或固定失效分类，不检查或展开上游错误正文。
// 返回：无效配置ERROR、取消INFO、期限WARN；后续有效构造只报告配置恢复，不解除旧预算的取消或到期。
func observeRequestBudget(ownerID uint64, err error) {
	if err == nil {
		if decision := requestBudgetFaults[0].Recovery(); decision.Emit {
			budgetLogger.Info("request budget configuration observed valid", "operation", "request_recovered", "owner_id", ownerID, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	index, level, reason := 0, slog.LevelError, "invalid"
	if err == context.Canceled {
		index, level, reason = 1, slog.LevelInfo, "canceled"
	} else if err == context.DeadlineExceeded {
		index, level, reason = 2, slog.LevelWarn, "deadline_exceeded"
	}
	if decision := requestBudgetFaults[index].Failure(); decision.Emit {
		budgetLogger.Log(context.Background(), level, "request budget operation declined", "operation", "request_reject", "owner_id", ownerID, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
