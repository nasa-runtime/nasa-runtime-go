package job

import (
	"context"
	"errors"
	"log/slog"
)

// observeFanoutAbsentCreationCancelRoot 业务作用：在普通根未知已发布共同保护后记录固定阶段结局，不以日志恢复清除原职责。
// 参数说明：
// - result：完整普通根确认或确定拒绝。
// - err：固定预算、容量、桶复验或普通根完成结局，不展开原异常正文。
// - sent：普通根命令是否已经取得发送许可，用于区分只读前提与持久发布责任。
// 返回：完整完成INFO，可控拒绝WARN，未知或证据损坏ERROR；有限限频和恢复不泄露业务材料，不清Node旧未知。
func (s *runtimeProfileState) observeFanoutAbsentCreationCancelRoot(result *FanoutAbsentCreationCancelRootResult, err error, sent bool) {
	if err == nil && result != nil && result.description != nil {
		for index := range s.fanoutAbsentCancelRoot {
			if decision := s.fanoutAbsentCancelRoot[index].Recovery(); decision.Emit {
				jobLogger.Info(
					"RedisJob absent fanout creation cancellation ordinary root recovered",
					"source_id", s.layout.source.id,
					"layout_id", s.layout.id,
					"operation", "fanout_absent_creation_cancel_root",
					"suppressed", decision.Suppressed,
					"event_sequence", decision.Sequence,
				)
			}
		}
		outcome, _ := result.description.Code.WireName()
		state, _ := result.description.State.WireName()
		jobLogger.Info(
			"RedisJob absent fanout creation cancellation ordinary root confirmed",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "fanout_absent_creation_cancel_root",
			"outcome", outcome,
			"state", state,
			"handoff_processed", result.description.ProcessedQueuedRuns,
			"handoff_cancelled", result.description.CancelledQueuedRuns,
			"handoff_delegated", result.description.ReapingDelegated,
		)
		return
	}
	index, reason, phase, level := 1, "unavailable", "bucket", slog.LevelError
	if sent {
		phase = "root"
	}
	switch {
	case err == ErrFanoutRootCancelUnknown:
		index, reason = 0, "unknown"
	case err == ErrSourceBusy:
		index, reason, level = 46, "capacity", slog.LevelWarn
	case err == ErrLayoutContext || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		index, reason, level = 47, "context", slog.LevelWarn
	case err == ErrFanoutRootCancelRejected && result != nil && result.description != nil:
		code := result.description.Code
		index = int(code) + 2
		reason, _ = code.WireName()
		switch code {
		case FanoutRootCancelNotWaiting, FanoutRootCancelNotCreating, FanoutRootCancelStaleOwner, FanoutRootCancelIntentMismatch, FanoutRootCancelRetentionLimit, FanoutRootCancelLimit, FanoutRootCancelPolicyMismatch, FanoutRootCancelHandoffRequired:
			level = slog.LevelWarn
		case FanoutRootCancelBucketRejected:
			bucket := result.description.BucketRefusalCode
			index = int(bucket) + 16
			reason, _ = bucket.WireName()
			phase = "bucket"
			switch bucket {
			case FanoutCancelFinalizationNotFound, FanoutCancelFinalizationStateMismatch, FanoutCancelFinalizationStale, FanoutCancelFinalizationIntentMismatch, FanoutCancelFinalizationLimit, FanoutCancelFinalizationRetentionLimit, FanoutCancelFinalizationIncomplete:
				level = slog.LevelWarn
			}
		}
	}
	if decision := s.fanoutAbsentCancelRoot[index].Failure(); decision.Emit {
		jobLogger.Log(
			context.Background(), level,
			"RedisJob absent fanout creation cancellation ordinary root refused",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "fanout_absent_creation_cancel_root",
			"phase", phase,
			"reason", reason,
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
}

// recoverFanoutAbsentCreationCancelRootCapacity 业务作用：实际借到来源额度后恢复固定容量诊断，不能重新开放准入或清除普通根未知。
// 参数说明: 无。
// 返回：仅发生过容量拒绝时输出恢复INFO，真实额度继续保留至本次所有工作和日志退出。
func (s *runtimeProfileState) recoverFanoutAbsentCreationCancelRootCapacity() {
	if decision := s.fanoutAbsentCancelRoot[46].Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob absent fanout creation cancellation ordinary root capacity recovered",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "fanout_absent_creation_cancel_root",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
}
