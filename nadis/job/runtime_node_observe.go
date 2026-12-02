package job

import (
	"context"
	"errors"
	"log/slog"
)

// logRuntimeNodeStopped 业务作用：在节点全门禁及永久排干意图已经生效后记录停止，真实输出由调用者的控制责任覆盖。
// 参数说明: 无。
// 返回：日志真正返回，不注销节点或结束旧业务。
func (s *runtimeNodeState) logRuntimeNodeStopped() {
	jobLogger.Info("RedisJob runtime node admission stopped", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "node_id", s.id, "operation", "runtime_node")
}

// observeRuntimeDraining 业务作用：共同门禁与排干心跳意图已经生效后，在独立受管调用中记录节点排干，避免输出阻塞主控。
// 参数说明：
// - ctx：该固定观测调用的有界预算，不能代替真实日志退出。
// 返回：日志真实返回时交付预算结果；不取消业务、撤销心跳或注销成员。
func (s *runtimeNodeState) observeRuntimeDraining(ctx context.Context) error {
	jobLogger.Info("RedisJob runtime node draining", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "node_id", s.id, "operation", "runtime_node")
	return ctx.Err()
}

// runtimeNodeReason 业务作用：将装配层失败映射到固定有界事件域，未知及未决优先于同时出现的取消。
// 参数说明：
// - err：组件固定错误或由固定步骤组成的有限错误集合，不读取错误正文。
// 返回：固定事件位置、原因及级别；不按声明、身份或任意外部文本建立日志状态。
func runtimeNodeReason(err error) (int, string, slog.Level) {
	switch {
	case errors.Is(err, ErrRuntimeNodeUnknown), errors.Is(err, ErrRuntimeNodeUnsettled):
		return 0, "unsettled", slog.LevelError
	case errors.Is(err, ErrRuntimeNodeBusy):
		return 1, "owner_active", slog.LevelWarn
	case errors.Is(err, ErrRuntimeNodeStopped):
		return 2, "stopped", slog.LevelWarn
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded), errors.Is(err, ErrLayoutContext):
		return 4, "context", slog.LevelWarn
	case errors.Is(err, ErrHandlerAuthority), errors.Is(err, ErrExecutorAuthorityExpired), errors.Is(err, ErrExecutorWithdrawn):
		return 3, "authority", slog.LevelWarn
	case errors.Is(err, ErrSourceBusy), errors.Is(err, ErrHandlerCapacity), errors.Is(err, ErrMaintenanceSourceBudget):
		return 6, "capacity", slog.LevelWarn
	case errors.Is(err, ErrLuaKeyPolicy):
		return 8, "lua_key_policy", slog.LevelError
	case errors.Is(err, ErrLuaKeyProbe):
		return 9, "lua_key_probe", slog.LevelWarn
	default:
		return 5, "control_failed", slog.LevelError
	}
}

// observeRuntimeNode 业务作用：在保护生效后输出有限失败或真实完成，不泄漏任务、身份、原始错误及持久材料。
// 参数说明：
// - err：已完成保护后的固定结局，未解决责任应已合并为固定类别。
// - finished：全部真实子owner、清理及日志已经退出后才使用的终态观察。
// 返回：锁外组件日志，失败限频并保留抑制数；完成不证明未知持久业务已经核对。
func (s *runtimeNodeState) observeRuntimeNode(err error, finished bool) {
	if err != nil {
		index, reason, level := runtimeNodeReason(err)
		if decision := s.events[index].Failure(); decision.Emit {
			jobLogger.Log(context.Background(), level, "RedisJob runtime node refused", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "node_id", s.id, "operation", "runtime_node", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	if finished {
		jobLogger.Info("RedisJob runtime node completed", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "node_id", s.id, "operation", "runtime_node", "failed", err != nil)
	}
}

// recoverRuntimeNode 业务作用：只在同一明确观察域恢复时保留此前抑制计数，不把排干当作持久未知已清除。
// 参数说明：
// - index：原固定事件位置，只由装配层固定调用点传入。
// 返回：有此前失败时输出恢复INFO，否则无日志，不重开节点准入。
func (s *runtimeNodeState) recoverRuntimeNode(index int) {
	if decision := s.events[index].Recovery(); decision.Emit {
		jobLogger.Info("RedisJob runtime node observation recovered", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "node_id", s.id, "operation", "runtime_node", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
