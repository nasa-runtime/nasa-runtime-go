package napp

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
	"nasa/nasecret"
)

var configRequestFaults [4][8]nalog.EventGate

// observeConfigRequests 业务作用：以固定门禁记录受管发布槽的构造、请求、发布与等待，不展开输入或业务错误。
// 参数说明：
// - phase：零为构造，一为请求，二为发布，三为关闭等待。
// - normal：是否正常返回，false保持异常退出分类。
// - err：只参与固定分类，原始错误、配置、目标名与材料不会进入日志。
// 返回：取消INFO，期限/容量/不可用/过期WARN，非法与异常ERROR；构造、发布等待、关闭等待及恢复INFO。
func observeConfigRequests(phase int, normal bool, err error) {
	operation := [4]string{"config_requests_prepare", "config_requests_use", "config_requests_publish", "config_requests_wait"}[phase]
	gates := &configRequestFaults[phase]
	if !normal || err != nil {
		index, reason, level := 7, "abnormal_exit", slog.LevelError
		if normal {
			switch {
			case errors.Is(err, ErrConfigRequestsFailed):
				index, reason = 6, "failed"
			case errors.Is(err, context.Canceled):
				index, reason, level = 0, "canceled", slog.LevelInfo
			case errors.Is(err, context.DeadlineExceeded):
				index, reason, level = 1, "deadline_exceeded", slog.LevelWarn
			case errors.Is(err, ErrConfigRequestsCapacity), errors.Is(err, nasecret.ErrSnapshotOwnerCapacity):
				index, reason, level = 2, "capacity", slog.LevelWarn
			case errors.Is(err, ErrConfigRequestsClosed), errors.Is(err, ErrConfigRequestsBusy):
				index, reason, level = 3, "unavailable", slog.LevelWarn
			case errors.Is(err, ErrConfigVersionStale), errors.Is(err, ErrConfigVersionExhausted):
				index, reason, level = 4, "generation", slog.LevelWarn
			default:
				index, reason = 5, "invalid_or_failed"
			}
		}
		if decision := gates[index].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "managed configuration request operation rejected", "operation", operation+"_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range gates {
		if decision := gates[index].Recovery(); decision.Emit {
			applicationLogger.Info("managed configuration request operation recovered", "operation", operation+"_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	if phase != 1 {
		applicationLogger.Info("managed configuration request operation completed", "operation", operation+"_complete")
	}
}
