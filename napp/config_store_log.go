package napp

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
)

var configStoreFault nalog.EventGate

// configStoreReason 业务作用：把发布与订阅拒绝映射到有限事件状态，不按版本或目标名分配门禁。
// 参数说明：
// - err：正常返回错误；nil表示异常退出。
// 返回：固定索引、原因和等级，正常取消INFO、资格或容量拒绝WARN、非法及异常ERROR。
func configStoreReason(err error) (int, string, slog.Level) {
	switch {
	case errors.Is(err, ErrConfigSecretBinding):
		return 0, "secret_binding", slog.LevelError
	case errors.Is(err, ErrConfigSecretRequired):
		return 0, "secret_required", slog.LevelError
	case errors.Is(err, ErrConfigStoreInvalid):
		return 0, "invalid", slog.LevelError
	case errors.Is(err, ErrConfigStoreClosed):
		return 1, "closed", slog.LevelWarn
	case errors.Is(err, ErrConfigVersionStale):
		return 2, "stale_version", slog.LevelWarn
	case errors.Is(err, ErrConfigSubscriptionCapacity):
		return 3, "capacity", slog.LevelWarn
	case errors.Is(err, ErrConfigVersionExhausted), errors.Is(err, ErrConfigSubscriptionExhausted):
		return 4, "sequence_exhausted", slog.LevelWarn
	case errors.Is(err, context.Canceled):
		return 5, "canceled", slog.LevelInfo
	case errors.Is(err, context.DeadlineExceeded):
		return 6, "deadline_exceeded", slog.LevelWarn
	default:
		return 7, "abnormal_exit", slog.LevelError
	}
}

// observeConfigStoreInvalid 业务作用：为没有有效实例的非法构造或调用保留固定拒绝证据。
// 参数说明: 无。
// 返回：无返回值，不记录无效视图或用户输入材料。
func observeConfigStoreInvalid() {
	if decision := configStoreFault.Failure(); decision.Emit {
		applicationLogger.Error("configuration store rejected", "operation", "config_store_instance", "reason", "invalid", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observeConfigStore 业务作用：在发布或订阅控制锁释放后记录真实终态，避免日志阻塞控制资格。
// 参数说明：
// - phase：发布或订阅的固定操作位置。
// - completed：状态是否已经成功裁决。
// - err：正常返回错误，未完成且nil表示异常退出。
// - identity：本次实际发布版本或订阅序号；0仅用于实例构造。
// 返回：成功与恢复INFO，失败按固定类别限频；每条事件保持自身版本，不追读较新视图。
func (s *ConfigStore) observeConfigStore(phase int, completed bool, err error, identity uint64) {
	operation := [...]string{"config_store_publish", "config_store_subscribe"}[phase]
	if !completed {
		index, reason, level := configStoreReason(err)
		if decision := s.faults[phase][index].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "configuration store operation rejected", "operation", operation, "owner_id", s.id, "result", "rejected", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range s.faults[phase] {
		if decision := s.faults[phase][index].Recovery(); decision.Emit {
			applicationLogger.Info("configuration store operation observed valid", "operation", operation, "owner_id", s.id, "result", "recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	if decision := configStoreFault.Recovery(); decision.Emit {
		applicationLogger.Info("configuration store instance observed valid", "operation", "config_store_instance", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	if identity == 0 {
		applicationLogger.Info("configuration store prepared", "operation", "config_store_prepare", "owner_id", s.id, "version", s.current.Load().snapshot.version, "subscriber_capacity", s.limit)
		return
	}
	key := "version"
	if phase == 1 {
		key = "subscription_id"
	}
	applicationLogger.Info("configuration store operation completed", "operation", operation, "owner_id", s.id, "result", "completed", key, identity)
}

// String 业务作用：阻止发布实例默认格式化展开配置和订阅目录。
// 参数说明: 无。
// 返回：固定类型标识。
func (s *ConfigStore) String() string {
	return "napp.ConfigStore{}"
}

// GoString 业务作用：保持详细发布实例格式化的材料保护。
// 参数说明: 无。
// 返回：固定类型标识。
func (s *ConfigStore) GoString() string {
	return s.String()
}

// LogValue 业务作用：避免结构化日志递归展示发布槽和订阅内容。
// 参数说明: 无。
// 返回：固定类型标识。
func (s *ConfigStore) LogValue() slog.Value {
	return slog.StringValue(s.String())
}

// String 业务作用：阻止订阅默认格式化展开最近配置值。
// 参数说明: 无。
// 返回：固定类型标识。
func (s *ConfigSubscription) String() string {
	return "napp.ConfigSubscription{}"
}

// GoString 业务作用：保持详细订阅格式化的材料保护。
// 参数说明: 无。
// 返回：固定类型标识。
func (s *ConfigSubscription) GoString() string {
	return s.String()
}

// LogValue 业务作用：避免结构化日志递归展示订阅视图和所属实例。
// 参数说明: 无。
// 返回：固定类型标识。
func (s *ConfigSubscription) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
