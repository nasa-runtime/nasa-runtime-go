package nasecret

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
)

var vaultFaults [3][7]nalog.EventGate

// observeVault 业务作用：观察固定adapter构造、读取和真实关闭等待的结果，避免失败输出泄漏远端信任信息。
// 参数说明：
// - stage：零为构造，一为完整读取，二为关闭等待。
// - success：本阶段真实完成，读取成功仍须由调用方取得结果所有权。
// - err：脱敏本地原因或context错误，未成功且nil表示异常退出。
// 返回：取消INFO、期限/容量/关闭后拒绝WARN、其它失败ERROR，成功和恢复INFO；固定门禁保留抑制数，不输出目标、token、key、原始错误或响应。
func observeVault(stage int, success bool, err error) {
	operation := [3]string{"vault_prepare", "vault_read", "vault_wait"}[stage]
	gates := &vaultFaults[stage]
	if !success {
		index, reason, level := 6, "abnormal_exit", slog.LevelError
		switch {
		case errors.Is(err, ErrVaultClose):
			index, reason = 5, "close_failed"
		case errors.Is(err, context.Canceled):
			index, reason, level = 0, "canceled", slog.LevelInfo
		case errors.Is(err, context.DeadlineExceeded):
			index, reason, level = 1, "deadline_exceeded", slog.LevelWarn
		case errors.Is(err, ErrVaultLimit):
			index, reason, level = 2, "capacity", slog.LevelWarn
		case errors.Is(err, ErrVaultClosed):
			index, reason, level = 3, "closed", slog.LevelWarn
		case err != nil:
			index, reason = 4, "invalid_or_failed"
		}
		if decision := gates[index].Failure(); decision.Emit {
			secretLogger.Log(context.Background(), level, "vault operation rejected", "operation", operation+"_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range gates {
		if decision := gates[index].Recovery(); decision.Emit {
			secretLogger.Info("vault operation recovered", "operation", operation+"_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	secretLogger.Info("vault operation completed", "operation", operation+"_complete")
}
