package job

import (
	"context"
	"log/slog"
)

// observeFanoutExecution 业务作用：以固定错误域报告只读载荷加载及恢复，保护和真实调用责任不能被日志替代。
// 参数说明：
// - err：封闭的读取、门禁或合同错误，不输出参数、分片身份、token或原始异常。
// 返回：成功冻结INFO，其余有限限频事件；状态锁不跨日志，失败调用方必须先永久撤权。
func (s *fanoutAttemptState) observeFanoutExecution(err error) {
	if err == nil {
		for index := range s.executionEvents {
			if decision := s.executionEvents[index].Recovery(); decision.Emit {
				jobLogger.Info("RedisJob fanout execution recovered",
					"source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id,
					"operation", "fanout_execution", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence,
				)
			}
		}
		jobLogger.Info("RedisJob fanout execution frozen",
			"source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "operation", "fanout_execution",
		)
		return
	}
	index, reason, level := 0, "unavailable", slog.LevelError
	switch err {
	case ErrExecutionRecord:
		index, reason = 1, "record"
	case ErrExecutionState:
		index, reason, level = 2, "state", slog.LevelWarn
	case ErrExecutionStaleOwner, ErrExecutionIdentity:
		index, reason, level = 3, "owner", slog.LevelWarn
	case ErrExecutionContract:
		index, reason, level = 4, "contract", slog.LevelWarn
	case ErrExecutionStorage:
		index, reason = 5, "storage"
	case ErrExecutionClock:
		index, reason = 6, "clock"
	case ErrExecutionFencing:
		index, reason = 7, "fencing"
	case ErrExecutionLimit:
		index, reason, level = 8, "limit", slog.LevelWarn
	case ErrLayoutUnconfirmed, ErrLayoutMismatch, ErrRuntimeProfileMismatch:
		index, reason = 9, "marker"
	case ErrFanoutAcceptRootRequest, ErrFanoutAcceptRootChanged, ErrFanoutAcceptRootVerification, ErrFanoutAcceptRootRejected:
		index, reason, level = 10, "root", slog.LevelWarn
	case ErrFanoutAcceptTargetRequest, ErrFanoutAcceptTargetVerification, ErrFanoutAcceptTargetInactive, ErrFanoutAcceptTargetStale, ErrFanoutAcceptTargetHeartbeat, ErrFanoutAcceptTargetRetention:
		index, reason, level = 11, "target", slog.LevelWarn
	case ErrFanoutAcceptMaterial:
		index, reason = 12, "material"
	case ErrSourceBusy:
		index, reason, level = 13, "capacity", slog.LevelWarn
	case ErrFanoutAttemptExpired:
		index, reason, level = 14, "expired", slog.LevelWarn
	case ErrFanoutAttemptStopped, ErrFanoutAttemptCancelled, ErrFanoutAttemptInactive, ErrFanoutAttemptCompletion, ErrLayoutContext:
		index, reason, level = 15, "closed", slog.LevelInfo
	}
	if decision := s.executionEvents[index].Failure(); decision.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob fanout execution refused",
			"source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id,
			"operation", "fanout_execution", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence,
		)
	}
}
