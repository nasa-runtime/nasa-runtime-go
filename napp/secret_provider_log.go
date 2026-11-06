package napp

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
	"nasa/nasecret"
)

var secretProviderFaults [4][7]nalog.EventGate

// observeSecretProvider 业务作用：以固定有界来源观察宿主授权、装配、集合准入和关闭等待，不泄漏信任根或token。
// 参数说明：
// - stage：零为授权冻结，一为完整装配，二为集合准入，三为退役等待。
// - success：本阶段真实完成；读取结果由adapter单独观察，不在本层重复记录其失败正文。
// - err：固定本地原因或context身份；失败且nil表示异常退出。
// 返回：取消INFO、期限/容量/已关闭WARN，其余失败ERROR；成功恢复与装配完成INFO，所有输出保留同步责任。
func observeSecretProvider(stage int, success bool, err error) {
	operation := [4]string{"secret_provider_policy", "secret_provider_build", "secret_provider_admission", "secret_provider_wait"}[stage]
	gates := &secretProviderFaults[stage]
	if !success {
		index, reason, level := 6, "abnormal_exit", slog.LevelError
		var materialError *nasecret.SecretError
		switch {
		case errors.Is(err, ErrSecretProviderClose):
			index, reason = 5, "close_failed"
		case errors.Is(err, context.Canceled):
			index, reason, level = 0, "canceled", slog.LevelInfo
		case errors.Is(err, context.DeadlineExceeded):
			index, reason, level = 1, "deadline_exceeded", slog.LevelWarn
		case errors.Is(err, ErrSecretProviderCapacity), errors.Is(err, nasecret.ErrVaultLimit), errors.As(err, &materialError) && (materialError.Kind() == nasecret.InputTooLarge || materialError.Kind() == nasecret.ReferenceLimit || materialError.Kind() == nasecret.ReadLimit):
			index, reason, level = 2, "capacity", slog.LevelWarn
		case errors.Is(err, ErrSecretProviderClosed):
			index, reason, level = 3, "closed", slog.LevelWarn
		case err != nil:
			index, reason = 4, "invalid_or_denied"
		}
		if decision := gates[index].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "provider operation rejected", "operation", operation+"_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range gates {
		if decision := gates[index].Recovery(); decision.Emit {
			applicationLogger.Info("provider operation recovered", "operation", operation+"_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	if stage != 2 {
		applicationLogger.Info("provider operation completed", "operation", operation+"_complete")
	}
}
