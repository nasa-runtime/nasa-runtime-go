package napp

import (
	"context"
	"errors"
	"time"

	"nasa/nalog"
)

var ErrShutdownBudget = errors.New("napp: invalid shutdown budget")
var shutdownBudgetFaults [2]nalog.EventGate

// SetShutdownTimeout 业务作用：在启动之前配置整条停机链的共享预算，避免逐组件或重复观察延长原截止时间。
// 参数说明：
// - timeout：首次停止起算的总时长，零表示不设置全局期限，正值最大365天。
// 返回：配置成功后nil；非法值或已经启动/停止拒绝，原配置保持不变，不创建尚未使用的计时器。
func (a *Application) SetShutdownTimeout(timeout time.Duration) (err error) {
	defer func() {
		observeShutdownBudget(err)
	}()
	if a == nil || a.gate == nil || timeout < 0 || timeout > 365*24*time.Hour {
		return ErrShutdownBudget
	}
	a.mu.Lock()
	if a.started {
		a.mu.Unlock()
		return ErrStarted
	}
	a.shutdownTimeout = timeout
	a.mu.Unlock()
	applicationLogger.Info("application shutdown budget configured", "operation", "shutdown_budget_configured", "owner_id", a.id, "timeout_ns", int64(timeout))
	return nil
}

// shutdownContext 业务作用：取得首次停止时冻结的排干预算，使所有组件和运行观察共用原绝对期限。
// 参数说明: 无。
// 返回：原标准context；未停止或未配置全局预算时没有期限，不向调用者交付取消权。
func (a *Application) shutdownContext() context.Context {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.shutdownCtx == nil {
		return context.Background()
	}
	return a.shutdownCtx
}

// waitCurrentStop 业务作用：仅观察已经登记的关闭尝试，原运行收尾不能隐式启动第二轮失败资源操作。
// 参数说明：
// - ctx：本次观察预算，不改变原Drain的截止时间。
// 返回：原尝试完成后的历史或等待错误；未请求停止拒绝，已失败尝试不自动重做。
func (a *Application) waitCurrentStop(ctx context.Context) error {
	a.mu.Lock()
	attempt, stopping := a.stopAttempt, a.stopping
	a.mu.Unlock()
	if !stopping {
		return ErrNotReady
	}
	if attempt == nil {
		return a.Snapshot().Err
	}
	return a.waitStopAttempt(ctx, attempt)
}

// observeShutdownBudget 业务作用：有限报告停机配置拒绝及恢复，固定状态不随调用者或配置值增长。
// 参数说明：
// - err：非法预算或启动后变更的固定错误，不检查任意错误正文。
// 返回：非法输入ERROR、已启动WARN、恢复INFO，所有输出在应用锁外执行。
func observeShutdownBudget(err error) {
	if err != nil {
		category := 0
		if err == ErrStarted {
			category = 1
		}
		if decision := shutdownBudgetFaults[category].Failure(); decision.Emit {
			if category == 1 {
				applicationLogger.Warn("application shutdown budget frozen", "operation", "shutdown_budget_reject", "reason", "already_started", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			} else {
				applicationLogger.Error("application shutdown budget rejected", "operation", "shutdown_budget_reject", "reason", "invalid_budget", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		return
	}
	for category := range shutdownBudgetFaults {
		if decision := shutdownBudgetFaults[category].Recovery(); decision.Emit {
			applicationLogger.Info("application shutdown budget accepted", "operation", "shutdown_budget_recovered", "category", category, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}
