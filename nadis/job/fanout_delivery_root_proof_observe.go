package job

import (
	"context"
	"log/slog"
)

// observeFanoutDeliveryProofRead 业务作用：以有限原因观察证明读取、Source保护及完整恢复，不泄露根合同或控制令牌。
// 参数说明：
// - err：固定读取结局，不展开原始客户端错误和持久正文。
// 返回：锁外限频日志；恢复只表示读取链返回完整观察，不改变接收权、Node保护或旧Unknown。
func (s *runtimeProfileState) observeFanoutDeliveryProofRead(err error) {
	if err == ErrLayoutContext {
		return
	}
	if err != nil {
		index, reason, level := 0, "unavailable", slog.LevelError
		switch err {
		case ErrFanoutDeliveryProofRecord:
			index, reason = 1, "record_invalid"
		case ErrFanoutDeliveryProofSource:
			index, reason = 2, "identity_mismatch"
		case ErrLayoutMismatch:
			index, reason = 3, "layout_mismatch"
		case ErrRuntimeProfileMismatch:
			index, reason = 4, "runtime_mismatch"
		case ErrLayoutUnconfirmed:
			index, reason, level = 5, "marker_absent", slog.LevelWarn
		case ErrSourceBusy:
			index, reason, level = 7, "capacity", slog.LevelWarn
		}
		if decision := s.fanoutDeliveryProofRead[index].Failure(); decision.Emit {
			jobLogger.Log(context.Background(), level, "RedisJob fanout delivery proof read refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "fanout_delivery_proof_read",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for i := range s.fanoutDeliveryProofRead {
		if decision := s.fanoutDeliveryProofRead[i].Recovery(); decision.Emit {
			jobLogger.Info("RedisJob fanout delivery proof read recovered",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "fanout_delivery_proof_read",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
}
