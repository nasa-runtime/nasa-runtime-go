package job

import (
	"context"
	"errors"
	"log/slog"
)

// observeFanoutAbsentCreationCancelFinalize 业务作用：在最终发布未知已触发共同保护后记录独立缺席取消的有限结局。
// 参数说明：
// - result：完整独立最终确认、严格采用或确定拒绝。
// - err：固定发布、配置、容量或上下文类别，不输出原异常和业务材料。
// 返回：最终确认INFO，可控拒绝WARN，未知或证据损坏ERROR；有限抑制与恢复不清旧责任，不披露根、事件、原原因或时刻。
func (s *runtimeProfileState) observeFanoutAbsentCreationCancelFinalize(result *FanoutAbsentCreationCancelFinalizationResult, err error) {
	if err == nil && result != nil && result.description != nil {
		for index := range s.fanoutAbsentCreationFinalize {
			if decision := s.fanoutAbsentCreationFinalize[index].Recovery(); decision.Emit {
				jobLogger.Info("RedisJob absent fanout creation final publication recovered",
					"source_id", s.layout.source.id,
					"layout_id", s.layout.id,
					"operation", "fanout_absent_creation_finalize",
					"suppressed", decision.Suppressed,
					"event_sequence", decision.Sequence,
				)
			}
		}
		outcome, _ := result.description.Code.WireName()
		jobLogger.Info("RedisJob absent fanout creation final publication confirmed",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "fanout_absent_creation_finalize",
			"outcome", outcome,
			"state", "CANCELLED",
		)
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
	if decision := s.fanoutAbsentCreationFinalize[index].Failure(); decision.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob absent fanout creation final publication refused",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "fanout_absent_creation_finalize",
			"reason", reason,
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
}

// recoverFanoutAbsentCreationCancelFinalizeCapacity 业务作用：实际借到来源额度后恢复固定容量诊断，不开放业务或解除旧最终未决。
// 参数说明: 无。
// 返回：仅发生过容量拒绝时输出恢复INFO，不改变持久状态或保留期限。
func (s *runtimeProfileState) recoverFanoutAbsentCreationCancelFinalizeCapacity() {
	if decision := s.fanoutAbsentCreationFinalize[30].Recovery(); decision.Emit {
		jobLogger.Info("RedisJob absent fanout creation final publication capacity recovered",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "fanout_absent_creation_finalize",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
}
