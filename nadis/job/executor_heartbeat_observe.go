package job

import (
	"context"
	"log/slog"
)

// observeHeartbeat 业务作用：按封闭类别记录续期、未知及先行撤权，回执可解释不代表本地执行路由已经恢复。
// 参数说明：
// - result：完整已知心跳事实，未知时为零结果。
// - err：固定调用结局，不展开请求、身份、时刻或底层错误材料。
// 返回：固定gate的限频拒绝与回执恢复，正常取消不升级ERROR；已知服务端拒绝对应的本地撤权已经先于本函数生效。
func (s *executorRegistryState) observeHeartbeat(result ExecutorHeartbeatResult, err error) {
	if err == ErrExecutorAuthorityExpired {
		if result.Code == ExecutorHeartbeatOK {
			jobLogger.Info(
				"RedisJob executor heartbeat receipt confirmed after local expiry",
				"source_id", s.profile.layout.source.id,
				"layout_id", s.profile.layout.id,
				"operation", "executor_heartbeat",
				"admission_withdrawn", true,
			)
		}
		s.observeAuthorityExpiry()
		return
	}
	if err == ErrLayoutContext || err == ErrExecutorHeartbeatInput || err == ErrExecutorHeartbeatUnconfirmed {
		return
	}
	if err == ErrExecutorCapabilityWithdrawn {
		s.observeCapabilityWithdrawal()
		return
	}
	if err == ErrExecutorRegistryBusy || err == ErrSourceBusy || err == ErrExecutorHeartbeatPending {
		reason := "operation_active"
		if err == ErrSourceBusy {
			reason = "source_capacity"
		} else if err == ErrExecutorHeartbeatPending {
			reason = "heartbeat_unresolved"
		}
		if decision := s.busy.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob executor heartbeat capacity refused",
				"source_id", s.profile.layout.source.id,
				"layout_id", s.profile.layout.id,
				"operation", "executor_heartbeat",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	if err == ErrExecutorWithdrawn {
		if decision := s.withdrawal.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob executor heartbeat admission refused",
				"source_id", s.profile.layout.source.id,
				"layout_id", s.profile.layout.id,
				"operation", "executor_heartbeat",
				"reason", "withdrawn",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	if err != nil {
		index, reason, level := 0, "unknown", slog.LevelError
		if err == ErrExecutorHeartbeatRejected {
			index = int(result.Code) - 1
			reasons := [...]string{
				"unknown",
				"expired",
				"stale_authority",
				"storage",
				"identity",
				"clock_contract",
				"revision",
				"replay",
				"capability",
				"state",
			}
			reason = reasons[index]
			if result.Code == ExecutorHeartbeatNotFound || result.Code == ExecutorHeartbeatStaleAuthority {
				level = slog.LevelWarn
			}
		} else if err != ErrExecutorHeartbeatUnknown {
			index, reason, level = 10, "confirmation", slog.LevelWarn
		}
		if decision := s.heartbeatFailures[index].Failure(); decision.Emit {
			jobLogger.Log(
				context.Background(), level, "RedisJob executor heartbeat refused",
				"source_id", s.profile.layout.source.id,
				"layout_id", s.profile.layout.id,
				"operation", "executor_heartbeat",
				"reason", reason,
				"admission_withdrawn", err == ErrExecutorHeartbeatRejected,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for index := range s.heartbeatFailures {
		if decision := s.heartbeatFailures[index].Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob executor heartbeat receipt recovered",
				"source_id", s.profile.layout.source.id,
				"layout_id", s.profile.layout.id,
				"operation", "executor_heartbeat",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
	jobLogger.Info(
		"RedisJob executor heartbeat receipt confirmed",
		"source_id", s.profile.layout.source.id,
		"layout_id", s.profile.layout.id,
		"operation", "executor_heartbeat",
	)
}
