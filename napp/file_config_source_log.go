package napp

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
	"nasa/naml"
)

var configSourceFault nalog.EventGate

// configSourceReason 业务作用：把候选失败归入固定日志来源，不输出路径、正文、凭据或原始异常。
// 参数说明：
// - err：阶段正常返回的错误；nil 表示阶段异常退出。
// 返回：固定容量索引、有限原因与级别；来源权限变化需要重启，取消不升级为执行错误。
func configSourceReason(err error) (int, string, slog.Level) {
	switch {
	case err == nil:
		return 7, "abnormal_exit", slog.LevelError
	case errors.Is(err, ErrConfigSourceInvalid):
		return 0, "invalid", slog.LevelError
	case errors.Is(err, ErrConfigSourceRestartRequired):
		return 1, "restart_required", slog.LevelWarn
	case errors.Is(err, context.Canceled):
		return 2, "canceled", slog.LevelInfo
	case errors.Is(err, context.DeadlineExceeded):
		return 3, "deadline_exceeded", slog.LevelWarn
	case errors.Is(err, ErrSecretProviderDeclarationsLimit):
		return 4, "capacity", slog.LevelWarn
	case errors.Is(err, ErrSecretProviderDeclarationsInvalid):
		return 0, "invalid", slog.LevelError
	}
	var failure *naml.ConfigError
	if errors.As(err, &failure) {
		switch failure.Kind() {
		case naml.Invalid:
			return 0, "invalid", slog.LevelError
		case naml.Limit:
			return 4, "capacity", slog.LevelWarn
		case naml.SourceChanged, naml.Missing:
			return 5, "source_changed", slog.LevelWarn
		}
	}
	return 6, "source_failed", slog.LevelError
}

// observeConfigSource 业务作用：记录来源候选和复验的真实终态，保持固定失败容量并在同阶段成功时报告恢复。
// 参数说明：
// - phase：启动、候选加载或来源复验的固定阶段位置。
// - completed：阶段已交付完整结果，不代表任何资源已应用。
// - err：正常返回的错误，异常退出不截获原始 panic 或 Goexit。
// 返回：无返回值；同步日志结束前调用仍有责任，事件不持控制锁或包含配置材料。
func (s *FileConfigSource) observeConfigSource(phase int, completed bool, err error) {
	operation := [...]string{"config_source_start", "config_source_load", "config_source_revalidate"}[phase]
	if !completed {
		index, reason, level := configSourceReason(err)
		if decision := s.faults[phase][index].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "configuration source rejected", "owner_id", s.id, "operation", operation, "result", "rejected", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range s.faults[phase] {
		if decision := s.faults[phase][index].Recovery(); decision.Emit {
			applicationLogger.Info("configuration source observed valid", "owner_id", s.id, "operation", operation, "result", "recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	if decision := configSourceFault.Recovery(); decision.Emit {
		applicationLogger.Info("configuration source instance observed valid", "operation", "config_source_instance", "result", "recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	applicationLogger.Info("configuration source completed", "owner_id", s.id, "operation", operation, "result", "completed")
}

// observeInvalidConfigSource 业务作用：为没有实例可承载状态的非法调用保留固定限频证据。
// 参数说明: 无。
// 返回：无返回值；不按调用参数分配日志状态。
func observeInvalidConfigSource() {
	if decision := configSourceFault.Failure(); decision.Emit {
		applicationLogger.Error("configuration source instance rejected", "operation", "config_source_instance", "result", "rejected", "reason", "invalid", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// String 业务作用：阻止普通格式化暴露冻结来源权威及借入根。
// 参数说明: 无。
// 返回：固定类型标识。
func (s *FileConfigSource) String() string {
	return "napp.FileConfigSource{}"
}

// GoString 业务作用：保持详细格式化的来源材料保护。
// 参数说明: 无。
// 返回：固定类型标识。
func (s *FileConfigSource) GoString() string {
	return s.String()
}

// LogValue 业务作用：避免结构化日志递归展开来源权限和环境材料。
// 参数说明: 无。
// 返回：固定类型标识。
func (s *FileConfigSource) LogValue() slog.Value {
	return slog.StringValue(s.String())
}

// String 业务作用：阻止普通格式化暴露候选配置及其来源。
// 参数说明: 无。
// 返回：固定类型标识。
func (c FileConfigCandidate) String() string {
	return "napp.FileConfigCandidate{}"
}

// GoString 业务作用：保持详细候选格式化的材料保护。
// 参数说明: 无。
// 返回：固定类型标识。
func (c FileConfigCandidate) GoString() string {
	return c.String()
}

// LogValue 业务作用：避免结构化日志展开完整候选或冻结权限。
// 参数说明: 无。
// 返回：固定类型标识。
func (c FileConfigCandidate) LogValue() slog.Value {
	return slog.StringValue(c.String())
}
