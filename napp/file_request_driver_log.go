package napp

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
)

var fileRequestDriverFaults [3][7]nalog.EventGate

// fileRequestDriverReason 业务作用：将刷新错误归入固定类别，不把候选或provider错误正文作为观察状态。
// 参数说明：
// - err：只参与分类的实际错误。
// 返回：有限门禁编号、固定原因和级别，失败权威优先于取消或期限。
func fileRequestDriverReason(err error) (int, string, slog.Level) {
	switch {
	case errors.Is(err, ErrConfigRequestsFailed), errors.Is(err, ErrConfigDriverExited):
		return 4, "owner_failed", slog.LevelError
	case errors.Is(err, context.Canceled):
		return 0, "canceled", slog.LevelInfo
	case errors.Is(err, context.DeadlineExceeded):
		return 1, "deadline_exceeded", slog.LevelWarn
	case errors.Is(err, ErrConfigReloadBusy), errors.Is(err, ErrConfigReloadStopped), errors.Is(err, ErrConfigRequestsClosed):
		return 2, "unavailable", slog.LevelWarn
	case errors.Is(err, ErrConfigReloadCapacity), errors.Is(err, ErrConfigSecretCapacity):
		return 3, "capacity", slog.LevelWarn
	case err == nil:
		return 6, "abnormal_exit", slog.LevelError
	default:
		return 5, "invalid_or_failed", slog.LevelError
	}
}

// observeFileRequestDriver 业务作用：有限记录驱动构造、单轮结论与等待，正常生效信息不含材料或来源。
// 参数说明：
// - phase：零为构造，一为单轮刷新，二为等待。
// - driver：成功取得独占借用权的实例，非法入口为nil。
// - err：实际错误，只输出固定分类。
// 返回：恢复与正常刷新INFO，取消INFO，期限和容量WARN，其余失败ERROR；全部I/O在控制锁外。
func observeFileRequestDriver(phase int, driver *FileConfigRequestDriver, err error) {
	operation := [3]string{"file_request_driver_prepare", "file_request_driver_scan", "file_request_driver_wait"}[phase]
	var state FileConfigRequestDriverState
	if driver != nil {
		state = driver.Snapshot()
	}
	gates := &fileRequestDriverFaults[phase]
	if err != nil || driver == nil {
		index, reason, level := fileRequestDriverReason(err)
		if decision := gates[index].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "file request driver operation rejected", "operation", operation+"_reject", "owner_id", state.OwnerID, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range gates {
		if decision := gates[index].Recovery(); decision.Emit {
			applicationLogger.Info("file request driver operation recovered", "operation", operation+"_recovered", "owner_id", state.OwnerID, "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	if phase != 2 {
		applicationLogger.Info("file request driver operation completed", "operation", operation+"_complete", "owner_id", state.OwnerID, "attempts", state.Attempts, "version", state.LastReload.Version, "changed", state.LastReload.Changed)
	}
}
