package job

import (
	"context"
	"log/slog"
)

// observeFanoutAcceptRoot 业务作用：以有限原因观察当前普通根复验及完整恢复，不把日志恢复解释为持久接收许可。
// 参数说明：
// - result：完整当前观察或仅含有限root拒绝code的结果。
// - err：固定组件结局，不展开原始客户端错误或证明正文。
// 返回：锁外限频事件，成功仅恢复已有诊断；不输出身份、令牌、参数或证明，不改变Node和Unknown责任。
func (s *runtimeProfileState) observeFanoutAcceptRoot(result *FanoutAcceptRootVerification, err error) {
	if err == ErrLayoutContext {
		return
	}
	if err == nil && result != nil && result.request != nil {
		for i := range s.fanoutAcceptRoot {
			if decision := s.fanoutAcceptRoot[i].Recovery(); decision.Emit {
				jobLogger.Info("RedisJob fanout accept root verification recovered",
					"source_id", s.layout.source.id,
					"layout_id", s.layout.id,
					"operation", "fanout_accept_root_verify",
					"suppressed", decision.Suppressed,
					"event_sequence", decision.Sequence,
				)
			}
		}
		return
	}
	index, reason, level := 0, "unavailable", slog.LevelError
	switch err {
	case ErrFanoutAcceptRootChanged:
		index, reason, level = 1, "proof_changed", slog.LevelWarn
	case ErrFanoutAcceptRootRequest:
		index, reason = 2, "declaration"
	case ErrFanoutDeliveryProofRecord:
		index, reason = 3, "proof_invalid"
	case ErrFanoutDeliveryProofSource:
		index, reason = 4, "identity_mismatch"
	case ErrSourceBusy:
		index, reason, level = 5, "capacity", slog.LevelWarn
	case ErrLayoutMismatch:
		index, reason = 6, "layout_mismatch"
	case ErrRuntimeProfileMismatch:
		index, reason = 7, "runtime_mismatch"
	case ErrLayoutUnconfirmed:
		index, reason, level = 8, "marker_absent", slog.LevelWarn
	case ErrFanoutAcceptRootRejected:
		if result != nil && result.description != nil {
			code := result.description.Root.Code
			if code >= FanoutRootWaitingStateMismatch && code <= FanoutRootWaitingRetentionLimit {
				index = 12 + int(code-FanoutRootWaitingStateMismatch)
				reason, _ = code.WireName()
				switch code {
				case FanoutRootWaitingStateMismatch, FanoutRootWaitingStaleOwner, FanoutRootWaitingJobDeleted, FanoutRootWaitingCancelled, FanoutRootWaitingDeadlineExpired, FanoutRootWaitingRetentionLimit:
					level = slog.LevelWarn
				}
			}
		}
	}
	if decision := s.fanoutAcceptRoot[index].Failure(); decision.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob fanout accept root verification refused",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "fanout_accept_root_verify",
			"reason", reason,
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
}
