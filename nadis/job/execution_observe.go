package job

import (
	"context"
	"log/slog"
)

// observeExecution 业务作用：按固定错误域记录执行材料拒绝与恢复，真实额度保留至锁外日志退出。
// 参数说明：
// - err：本次固定读取或合同错误，不携带Run、token、schema、载荷或原始异常正文。
// 返回：成功冻结INFO，已撤权的取消及过期沿原owner事件交付，其余有界限频并保留恢复抑制摘要；不开放执行门禁。
func (s *runAttemptState) observeExecution(err error) {
	if err == ErrLayoutContext || err == ErrRunAttemptStopped || err == ErrRunAttemptExpired || err == ErrRunAttemptCancelled {
		return
	}
	if err == nil {
		for index := range s.profile.executionRead {
			if decision := s.profile.executionRead[index].Recovery(); decision.Emit {
				jobLogger.Info("RedisJob execution material recovered",
					"source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id,
					"operation", "execution_read", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence,
				)
			}
		}
		jobLogger.Info("RedisJob execution material frozen",
			"source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "operation", "execution_read",
		)
		return
	}
	index, reason, level := 0, "unavailable", slog.LevelError
	switch err {
	case ErrExecutionRecord:
		index, reason = 1, "record"
	case ErrExecutionIdentity:
		index, reason = 2, "identity"
	case ErrExecutionState:
		index, reason, level = 3, "state", slog.LevelWarn
	case ErrExecutionStaleOwner:
		index, reason, level = 4, "owner", slog.LevelWarn
	case ErrExecutionContract:
		index, reason, level = 5, "contract", slog.LevelWarn
	case ErrExecutionStorage:
		index, reason = 6, "storage"
	case ErrExecutionClock:
		index, reason = 7, "clock"
	case ErrExecutionFencing:
		index, reason = 8, "fencing"
	case ErrExecutionLimit:
		index, reason, level = 9, "limit", slog.LevelWarn
	case ErrLayoutUnconfirmed:
		index, reason, level = 10, "marker_absent", slog.LevelWarn
	case ErrLayoutMismatch:
		index, reason = 11, "layout"
	case ErrRuntimeProfileMismatch:
		index, reason = 12, "runtime"
	case ErrSourceBusy:
		index, reason, level = 13, "capacity", slog.LevelWarn
	}
	if decision := s.profile.executionRead[index].Failure(); decision.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob execution material refused",
			"source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id,
			"operation", "execution_read", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence,
		)
	}
}
