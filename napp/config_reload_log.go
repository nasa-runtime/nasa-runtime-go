package napp

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
)

var configReloadConstructionFaults [16]nalog.EventGate

// configReloadReason 业务作用：把配置owner的来源、资格与回收失败映射到固定日志类别。
// 参数说明：
// - err：正常返回错误，nil表示异常退出；不读取其原始正文。
// 返回：固定索引、原因和级别，回收责任未证明释放时保持ERROR，普通等待期限为WARN。
func configReloadReason(err error) (int, string, slog.Level) {
	switch {
	case errors.Is(err, ErrConfigReloadRestartRequired):
		return 1, "restart_required", slog.LevelWarn
	case errors.Is(err, ErrConfigReloadInvalid), errors.Is(err, ErrConfigApplyInvalid):
		return 0, "invalid", slog.LevelError
	case errors.Is(err, ErrConfigReloadBusy):
		return 8, "busy", slog.LevelWarn
	case errors.Is(err, ErrConfigReloadStopped), errors.Is(err, ErrConfigStoreClosed), errors.Is(err, ErrClosed):
		return 9, "stopped", slog.LevelWarn
	case errors.Is(err, ErrConfigReloadRelease):
		return 10, "release_pending", slog.LevelError
	case errors.Is(err, ErrConfigVersionStale), errors.Is(err, ErrConfigObservationStale):
		return 11, "stale", slog.LevelWarn
	case errors.Is(err, ErrConfigReloadValidation):
		return 12, "validation", slog.LevelError
	case errors.Is(err, ErrNotReady):
		return 13, "not_ready", slog.LevelWarn
	case errors.Is(err, ErrConfigReloadCapacity), errors.Is(err, ErrConfigViewCapacity):
		return 14, "capacity", slog.LevelWarn
	case errors.Is(err, ErrConfigVersionExhausted), errors.Is(err, ErrConfigObservationExhausted):
		return 15, "sequence_exhausted", slog.LevelWarn
	default:
		return configSourceReason(err)
	}
}

// observeConfigReloadConstruction 业务作用：为初始绑定的成功与失败保留有限证据，不按候选内容创建日志状态。
// 参数说明：
// - reloader：成功交付的owner，失败时为nil。
// - err：正常失败原因，异常退出时可能为nil。
// 返回：同步日志责任；不输出来源、路径、准备器或校验错误正文。
func observeConfigReloadConstruction(reloader *FileConfigReloader, err error) {
	if reloader == nil {
		index, reason, level := configReloadReason(err)
		if decision := configReloadConstructionFaults[index].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "configuration reload owner rejected", "operation", "config_reload_construct", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range configReloadConstructionFaults {
		if decision := configReloadConstructionFaults[index].Recovery(); decision.Emit {
			applicationLogger.Info("configuration reload owner observed valid", "operation", "config_reload_construct_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	applicationLogger.Info("configuration reload owner prepared", "operation", "config_reload_prepare", "owner_id", reloader.id, "version", reloader.current.version, "targets", len(reloader.targets), "retained_capacity", reloader.options.RetainedBytes)
}

// observeConfigReload 业务作用：记录一次候选处理的真实结论，发布后回收失败仍保留已发布事实。
// 参数说明：
// - report：本次来源观察、期望版本与目标应用计数，准备早退时可能为零。
// - err：正常返回错误，不展开其原文。
// - normal：是否正常走到终态，异常已先停止后续重载。
// 返回：日志实际完成前唯一名额仍被占用；所有状态观察与输出均不持控制锁。
func (r *FileConfigReloader) observeConfigReload(report ConfigReloadReport, err error, normal bool) {
	if !normal || err != nil {
		index, reason, level := configReloadReason(err)
		if !normal {
			index, reason, level = 7, "abnormal_exit", slog.LevelError
		}
		if decision := r.faults[index].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "configuration reload ended with failure", "operation", "config_reload_reject", "owner_id", r.id, "reason", reason, "published", report.Changed, "version", report.Version, "observation_revision", report.ObservationRevision, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range r.faults {
		if decision := r.faults[index].Recovery(); decision.Emit {
			applicationLogger.Info("configuration reload observed valid", "operation", "config_reload_recovered", "owner_id", r.id, "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	applicationLogger.Info("configuration reload completed", "operation", "config_reload_complete", "owner_id", r.id, "version", report.Version, "observation_revision", report.ObservationRevision, "changed", report.Changed, "applied", report.Applied, "failed", report.Failed, "restart_required", report.RestartRequired)
}

// observeConfigReloadWait 业务作用：为真实等待和回收重试记录当前责任，期限不代表对象已退出。
// 参数说明：
// - err：等待或回收结论，nil表示本次实际处理成功。
// 返回：有限拒绝及恢复事件，成功记录当前待回收数量，不把尚在终态日志中的调用标为已完成。
func (r *FileConfigReloader) observeConfigReloadWait(err error) {
	if err != nil {
		r.observeConfigReload(ConfigReloadReport{OwnerID: r.id}, err, true)
		return
	}
	for _, index := range []int{2, 3, 10} {
		if decision := r.faults[index].Recovery(); decision.Emit {
			applicationLogger.Info("configuration reload responsibility observed complete", "operation", "config_reload_wait_recovered", "owner_id", r.id, "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	state := r.Snapshot()
	applicationLogger.Info("configuration reload responsibilities observed", "operation", "config_reload_wait", "owner_id", r.id, "version", state.Version, "stop_requested", state.StopRequested, "pending_resources", state.PendingResources)
}

// String 业务作用：阻止普通格式化展开来源、有效配置及资源owner。
// 参数说明: 无。
// 返回：固定类型标识。
func (r *FileConfigReloader) String() string {
	return "napp.FileConfigReloader{}"
}

// GoString 业务作用：保持详细格式化的配置材料保护。
// 参数说明: 无。
// 返回：固定类型标识。
func (r *FileConfigReloader) GoString() string {
	return r.String()
}

// LogValue 业务作用：避免结构化日志递归读取配置owner内部材料。
// 参数说明: 无。
// 返回：固定类型标识。
func (r *FileConfigReloader) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
