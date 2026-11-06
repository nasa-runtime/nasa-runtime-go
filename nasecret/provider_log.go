package nasecret

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
)

var secretProviderFaults [3][5]nalog.EventGate

// observeSecretProvider 业务作用：观察固定注册、来源绑定和真实读取责任，使用有界门禁避免重复故障淹没日志。
// 参数说明：
// - stage：零为注册表构造，一为来源绑定，二为完整adapter读取。
// - success：当前阶段已真实完成，读取成功不代表完整材料或业务资源已发布。
// - err：正常失败，未成功且nil表示异常退出，不向日志转发底层正文。
// 返回：取消INFO、期限和容量WARN、其它失败ERROR；成功及恢复INFO，不包含名称、key、adapter、材料或原始错误。
func observeSecretProvider(stage int, success bool, err error) {
	operation := [3]string{"secret_provider_registry", "secret_provider_bind", "secret_provider_read"}[stage]
	gates := &secretProviderFaults[stage]
	if !success {
		index, reason, level := 4, "abnormal_exit", slog.LevelError
		var failure *SecretError
		switch {
		case errors.Is(err, context.Canceled):
			index, reason, level = 0, "canceled", slog.LevelInfo
		case errors.Is(err, context.DeadlineExceeded):
			index, reason, level = 1, "deadline_exceeded", slog.LevelWarn
		case errors.As(err, &failure) && (failure.Kind() == ProviderLimit || failure.Kind() == InputTooLarge || failure.Kind() == ReadLimit):
			index, reason, level = 2, "capacity", slog.LevelWarn
		case err != nil:
			index, reason = 3, "invalid_or_failed"
		}
		if decision := gates[index].Failure(); decision.Emit {
			secretLogger.Log(context.Background(), level, "secret provider operation rejected", "operation", operation+"_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range gates {
		if decision := gates[index].Recovery(); decision.Emit {
			secretLogger.Info("secret provider operation recovered", "operation", operation+"_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	secretLogger.Info("secret provider operation completed", "operation", operation+"_complete")
}
