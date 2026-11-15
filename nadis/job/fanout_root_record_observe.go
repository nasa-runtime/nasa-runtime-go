package job

import (
	"context"
	"log/slog"
)

// observeFanoutRootRead 业务作用：以固定来源观察根读取保护及真实回执恢复，缺席和取消不被当成故障。
// 参数说明：
// - err：固定业务结局，不展开根身份、来源正文、游标或取消原因。
// 返回：锁外有界限频事件；恢复只说明读取链可用，不证明监视器、执行权或节点资格恢复。
func (s *layoutState) observeFanoutRootRead(err error) {
	if err == ErrSourceBusy {
		if decision := s.fanoutRootReadBusy.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob fanout root read capacity refused",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "fanout_root_read",
				"reason", "capacity",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	if err == ErrLayoutContext {
		return
	}
	if err != nil {
		index, reason, level := 0, "unavailable", slog.LevelError
		switch err {
		case ErrFanoutRootRecord:
			index, reason = 1, "record_invalid"
		case ErrFanoutRootSource:
			index, reason = 2, "identity_mismatch"
		case ErrLayoutMismatch:
			index, reason = 3, "layout_mismatch"
		case ErrLayoutUnconfirmed:
			index, reason, level = 4, "layout_absent", slog.LevelWarn
		}
		if decision := s.fanoutRootRead[index].Failure(); decision.Emit {
			jobLogger.Log(
				context.Background(), level, "RedisJob fanout root read refused",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "fanout_root_read",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for index := range s.fanoutRootRead {
		if decision := s.fanoutRootRead[index].Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob fanout root read receipt recovered",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "fanout_root_read",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
}
