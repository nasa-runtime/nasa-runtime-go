package napp

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
	"nasa/naml"
	"nasa/nasecret"
)

var configSecretFaults [2][8]nalog.EventGate

// observeConfigSecret 业务作用：保留固定配置材料权限与准备阶段的拒绝、恢复和完成，不输出材料或定位符。
// 参数说明：
// - stage：零为宿主策略冻结，一为配置材料准备。
// - success：是否完整得到可交付结果，准备完成不表示应用已发布。
// - err：正常失败，未完成且nil表示异常退出。
// 返回：同步输出仍归原调用；取消INFO、容量、期限或已知来源变化WARN、失配与失败ERROR，每阶段使用固定门禁。
func observeConfigSecret(stage int, success bool, err error) {
	operation := [2]string{"config_secret_policy", "config_secret_prepare"}[stage]
	gates := &configSecretFaults[stage]
	if !success {
		index, reason, level := 6, "abnormal_exit", slog.LevelError
		var materialErr *nasecret.SecretError
		var configErr *naml.ConfigError
		switch {
		case errors.Is(err, context.Canceled):
			index, reason, level = 0, "canceled", slog.LevelInfo
		case errors.Is(err, context.DeadlineExceeded):
			index, reason, level = 1, "deadline_exceeded", slog.LevelWarn
		case errors.Is(err, ErrConfigSecretCapacity):
			index, reason, level = 2, "capacity", slog.LevelWarn
		case errors.As(err, &materialErr) && (materialErr.Kind() == nasecret.InputTooLarge || materialErr.Kind() == nasecret.TooLarge || materialErr.Kind() == nasecret.SnapshotLimit || materialErr.Kind() == nasecret.ReferenceLimit || materialErr.Kind() == nasecret.ReadLimit || materialErr.Kind() == nasecret.ProviderLimit):
			index, reason, level = 2, "capacity", slog.LevelWarn
		case errors.As(err, &materialErr) && materialErr.Kind() == nasecret.SourceChanged:
			index, reason, level = 7, "source_changed", slog.LevelWarn
		case errors.Is(err, ErrConfigSecretDenied), errors.As(err, &configErr) && configErr.Kind() == naml.Denied:
			index, reason = 3, "access_denied"
		case errors.Is(err, ErrConfigSecretMissing):
			index, reason = 4, "input_missing"
		case err != nil:
			index, reason = 5, "invalid"
		}
		if decision := gates[index].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "configuration secret operation rejected", "operation", operation+"_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range gates {
		if decision := gates[index].Recovery(); decision.Emit {
			applicationLogger.Info("configuration secret operation recovered", "operation", operation+"_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	applicationLogger.Info("configuration secret operation completed", "operation", operation+"_complete")
}
