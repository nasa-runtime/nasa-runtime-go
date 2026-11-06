package nasecret

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
)

var snapshotOwnerFaults [4][7]nalog.EventGate

// observeSnapshotOwner 业务作用：在固定来源中观察私有副本构造、请求作用域、复制准入与真实关闭，不输出材料身份或正文。
// 参数说明：
// - stage：零为构造，一为业务作用域，二为复制准入，三为关闭等待。
// - success：本阶段正常完成，复制准入不替代底层Copy实际结果。
// - err：本地错误或回调原错误，仅用于有限分类，不输出错误文本；未成功且nil表示异常退出。
// 返回：取消INFO，期限/容量/关闭拒绝WARN，业务或关闭失败ERROR，构造/等待完成和恢复INFO；同步日志继续保留实际责任。
func observeSnapshotOwner(stage int, success bool, err error) {
	operation := [4]string{"secret_owner_prepare", "secret_owner_use", "secret_owner_copy_access", "secret_owner_wait"}[stage]
	gates := &snapshotOwnerFaults[stage]
	if !success {
		index, reason, level := 6, "abnormal_exit", slog.LevelError
		switch {
		case errors.Is(err, context.Canceled):
			index, reason, level = 0, "canceled", slog.LevelInfo
		case errors.Is(err, context.DeadlineExceeded):
			index, reason, level = 1, "deadline_exceeded", slog.LevelWarn
		case errors.Is(err, ErrSnapshotOwnerCapacity):
			index, reason, level = 2, "capacity", slog.LevelWarn
		case errors.Is(err, ErrSnapshotOwnerClosed):
			index, reason, level = 3, "closed", slog.LevelWarn
		case errors.Is(err, ErrSnapshotOwnerClose):
			index, reason = 4, "close_failed"
		case err != nil:
			index, reason = 5, "invalid_or_failed"
		}
		if decision := gates[index].Failure(); decision.Emit {
			secretLogger.Log(context.Background(), level, "secret snapshot owner operation rejected", "operation", operation+"_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range gates {
		if decision := gates[index].Recovery(); decision.Emit {
			secretLogger.Info("secret snapshot owner operation recovered", "operation", operation+"_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	if stage == 0 || stage == 3 {
		secretLogger.Info("secret snapshot owner operation completed", "operation", operation+"_complete")
	}
}
