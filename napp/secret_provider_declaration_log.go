package napp

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
	"nasa/naml"
)

var secretProviderDeclarationFaults [5]nalog.EventGate

// observeSecretProviderDeclarations 业务作用：在固定有界来源中记录provider声明拒绝与恢复，不输出信任根定位符。
// 参数说明：
// - success：完整目录已通过校验，不代表凭据读取或网络发流成功。
// - err：脱敏错误或context身份；失败且nil表示异常退出。
// 返回：取消INFO、期限/容量WARN、其它失败ERROR，完整完成与恢复INFO；同步输出保留原调用责任。
func observeSecretProviderDeclarations(success bool, err error) {
	if !success {
		index, reason, level := 4, "abnormal_exit", slog.LevelError
		var configErr *naml.ConfigError
		switch {
		case errors.Is(err, context.Canceled):
			index, reason, level = 0, "canceled", slog.LevelInfo
		case errors.Is(err, context.DeadlineExceeded):
			index, reason, level = 1, "deadline_exceeded", slog.LevelWarn
		case errors.Is(err, ErrSecretProviderDeclarationsLimit), errors.As(err, &configErr) && configErr.Kind() == naml.Limit:
			index, reason, level = 2, "capacity", slog.LevelWarn
		case err != nil:
			index, reason = 3, "invalid"
		}
		if decision := secretProviderDeclarationFaults[index].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "provider declaration rejected", "operation", "secret_provider_declarations_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range secretProviderDeclarationFaults {
		if decision := secretProviderDeclarationFaults[index].Recovery(); decision.Emit {
			applicationLogger.Info("provider declarations recovered", "operation", "secret_provider_declarations_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	applicationLogger.Info("provider declarations completed", "operation", "secret_provider_declarations_complete")
}
