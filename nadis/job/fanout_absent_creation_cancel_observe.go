package job

import (
	"context"
	"errors"
	"log/slog"
)

// observeFanoutAbsentCreationCancel 业务作用：在共同未知保护已生效后输出整桶缺席屏障的有限阶段诊断。
// 参数说明：
// - result：完整屏障确认或确定拒绝，不展开原控制材料。
// - err：固定组件或上下文结局，不输出原始异常。
// 返回：确认INFO，可控拒绝WARN，未知或证据损坏ERROR；有限抑制与恢复不清除旧责任，也不记录身份、快照、原因或时刻。
func (s *runtimeProfileState) observeFanoutAbsentCreationCancel(result *FanoutAbsentCreationCancelResult, err error) {
	if err == nil && result != nil && result.description != nil {
		for index := range s.fanoutAbsentCreationCancel {
			if decision := s.fanoutAbsentCreationCancel[index].Recovery(); decision.Emit {
				jobLogger.Info("RedisJob absent fanout creation cancellation recovered",
					"source_id", s.layout.source.id,
					"layout_id", s.layout.id,
					"operation", "fanout_absent_creation_cancel",
					"suppressed", decision.Suppressed,
					"event_sequence", decision.Sequence,
				)
			}
		}
		outcome, _ := result.description.Code.WireName()
		jobLogger.Info("RedisJob absent fanout creation cancellation confirmed",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "fanout_absent_creation_cancel",
			"outcome", outcome,
		)
		return
	}
	index, phase, reason, level := 1, "bucket", "unavailable", slog.LevelError
	switch {
	case err == ErrFanoutCancelUnknown:
		index, reason = 0, "unknown"
	case err == ErrFanoutCancelVerification:
		index, phase, reason = 15, "root", "verification"
	case err == ErrSourceBusy:
		index, reason, level = 46, "capacity", slog.LevelWarn
	case err == ErrLayoutContext || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		index, reason, level = 47, "context", slog.LevelWarn
	case err == ErrFanoutCancelRejected && result != nil && result.description != nil:
		if root := result.description.RootRefusalCode; root != 0 {
			index, phase = 16+int(root), "root"
			reason, _ = root.WireName()
			switch root {
			case FanoutRootPrepareStateMismatch, FanoutRootPrepareStaleOwner, FanoutRootPrepareIntentMismatch, FanoutRootPrepareRetentionLimit:
				level = slog.LevelWarn
			}
		} else {
			code := result.description.Code
			index = 1 + int(code)
			reason, _ = code.WireName()
			switch code {
			case FanoutCancelStateMismatch, FanoutCancelIntentMismatch, FanoutCancelRetentionLimit, FanoutCancelLimit:
				level = slog.LevelWarn
			}
		}
	}
	if decision := s.fanoutAbsentCreationCancel[index].Failure(); decision.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob absent fanout creation cancellation refused",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "fanout_absent_creation_cancel",
			"phase", phase,
			"reason", reason,
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
}

// recoverFanoutAbsentCreationCancelCapacity 业务作用：实际借到来源额度后恢复固定容量诊断，不解除原未知保护。
// 参数说明: 无。
// 返回：仅发生过容量拒绝时输出恢复INFO；真实来源额度继续保留至操作及日志退出。
func (s *runtimeProfileState) recoverFanoutAbsentCreationCancelCapacity() {
	if decision := s.fanoutAbsentCreationCancel[46].Recovery(); decision.Emit {
		jobLogger.Info("RedisJob absent fanout creation cancellation capacity recovered",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "fanout_absent_creation_cancel",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
}
