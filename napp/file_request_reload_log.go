package napp

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
	"nasa/nasecret"
)

var fileRequestFaults [3][7]nalog.EventGate

// observeFileRequests 业务作用：以固定有限分类记录文件请求入口的准备、重载和等待，不展开来源或材料身份。
// 参数说明：
// - phase：零为构造，一为重载，二为关闭等待。
// - report：只包含已经接受的来源观察、请求版本与退役事实。
// - normal：实际调用是否正常返回，异常保持独立ERROR分类。
// - err：只用于固定裁决，不输出正文、路径、ID或摘要。
// 返回：成功及恢复INFO，取消INFO，期限和容量等可控拒绝WARN，其余失败ERROR；不持控制锁输出。
func observeFileRequests(phase int, report FileConfigRequestReport, normal bool, err error) {
	operation := [3]string{"file_requests_prepare", "file_requests_reload", "file_requests_wait"}[phase]
	gates := &fileRequestFaults[phase]
	if !normal || err != nil {
		index, reason, level := 6, "abnormal_exit", slog.LevelError
		if normal {
			switch {
			case errors.Is(err, ErrConfigRequestsFailed):
				index, reason = 5, "protected"
			case errors.Is(err, context.Canceled):
				index, reason, level = 0, "canceled", slog.LevelInfo
			case errors.Is(err, context.DeadlineExceeded):
				index, reason, level = 1, "deadline_exceeded", slog.LevelWarn
			case errors.Is(err, ErrConfigReloadBusy), errors.Is(err, ErrConfigReloadStopped), errors.Is(err, ErrConfigRequestsClosed):
				index, reason, level = 2, "unavailable", slog.LevelWarn
			case errors.Is(err, ErrConfigReloadCapacity), errors.Is(err, ErrConfigSecretCapacity), errors.Is(err, nasecret.ErrSnapshotOwnerCapacity):
				index, reason, level = 3, "capacity", slog.LevelWarn
			case errors.Is(err, ErrConfigReloadRestartRequired), errors.Is(err, ErrConfigSourceRestartRequired), errors.Is(err, ErrConfigObservationStale), errors.Is(err, ErrConfigVersionExhausted):
				index, reason, level = 4, "source_or_generation", slog.LevelWarn
			default:
				index, reason = 5, "invalid_or_failed"
			}
		}
		if decision := gates[index].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "file configuration requests rejected", "operation", operation+"_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence, "version", report.Version, "changed", report.Changed)
		}
		return
	}
	for index := range gates {
		if decision := gates[index].Recovery(); decision.Emit {
			applicationLogger.Info("file configuration requests recovered", "operation", operation+"_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	applicationLogger.Info("file configuration requests completed", "operation", operation+"_complete", "observation_revision", report.ObservationRevision, "version", report.Version, "changed", report.Changed, "retirement_complete", report.RetirementComplete)
}
