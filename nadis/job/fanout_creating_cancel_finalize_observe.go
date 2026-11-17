package job

import (
	"context"
	"errors"
	"log/slog"
)

// observeFanoutCreatingFinalize 业务作用：在未知最终发布已触发共同保护后记录固定结局，不把诊断恢复或根终态当作旧责任已清除。
// 参数说明：
// - result：完整最终确认、严格采用或确定拒绝回执。
// - err：固定发布、配置、容量或上下文类别，不展开原异常和业务材料。
// 返回：最终确认INFO、可控拒绝WARN、未知或证据损坏ERROR，有限限频与恢复不清未决；不披露根、事件、原原因、时刻或令牌。
func (s *runtimeProfileState) observeFanoutCreatingFinalize(result *FanoutCreatingCancelFinalizationResult, err error) {
	if err == nil && result != nil && result.description != nil {
		for index := range s.fanoutCreatingFinalize {
			if decision := s.fanoutCreatingFinalize[index].Recovery(); decision.Emit {
				jobLogger.Info("RedisJob fanout creating cancellation final publication recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_creating_finalize", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		outcome, _ := result.description.Code.WireName()
		jobLogger.Info("RedisJob fanout creating cancellation final publication confirmed", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_creating_finalize", "outcome", outcome, "state", "CANCELLED")
		return
	}
	index, reason, level := 1, "unavailable", slog.LevelError
	switch {
	case err == ErrFanoutCancelFinalizationUnknown:
		index, reason = 0, "unknown"
	case err == ErrSourceBusy:
		index, reason, level = 30, "capacity", slog.LevelWarn
	case err == ErrLayoutContext || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		index, reason, level = 31, "context", slog.LevelWarn
	case err == ErrFanoutCancelFinalizationRejected && result != nil && result.description != nil:
		code := result.description.Code
		index = int(code) + 1
		reason, _ = code.WireName()
		switch code {
		case FanoutCancelFinalizationNotFound, FanoutCancelFinalizationStateMismatch, FanoutCancelFinalizationStale, FanoutCancelFinalizationIntentMismatch, FanoutCancelFinalizationLimit, FanoutCancelFinalizationRetentionLimit, FanoutCancelFinalizationIncomplete:
			level = slog.LevelWarn
		}
	}
	if decision := s.fanoutCreatingFinalize[index].Failure(); decision.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob fanout creating cancellation final publication refused", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_creating_finalize", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// recoverFanoutCreatingFinalizeCapacity 业务作用：实际借到来源额度后恢复固定容量诊断，不开放业务准入或清除最终发布未决。
// 参数说明: 无。
// 返回：仅发生过容量拒绝时输出恢复INFO，不改变持久状态或保留期限。
func (s *runtimeProfileState) recoverFanoutCreatingFinalizeCapacity() {
	if decision := s.fanoutCreatingFinalize[30].Recovery(); decision.Emit {
		jobLogger.Info("RedisJob fanout creating cancellation final publication capacity recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_creating_finalize", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
