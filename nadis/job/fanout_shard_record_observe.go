package job

import (
	"context"
	"log/slog"
)

// observeFanoutShardRead 业务作用：以固定事件域观察shard读取保护与真实回执恢复，不将正常缺席或取消当成故障。
// 参数说明：
// - err：读取的固定结局，不展开参数、目标身份、assignment或执行权材料。
// 返回：锁外有界限频事件；恢复只表明读取链可用，不证明shard仍可领取或执行。
func (s *layoutState) observeFanoutShardRead(err error) {
	if err == ErrSourceBusy {
		if decision := s.fanoutShardReadBusy.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob fanout shard read capacity refused",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "fanout_shard_read",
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
		case ErrFanoutShardRecord:
			index, reason = 1, "record_invalid"
		case ErrFanoutShardSource:
			index, reason = 2, "identity_mismatch"
		case ErrFanoutShardProtocol:
			index, reason, level = 3, "protocol_mismatch", slog.LevelWarn
		case ErrLayoutMismatch:
			index, reason = 4, "layout_mismatch"
		case ErrLayoutUnconfirmed:
			index, reason, level = 5, "layout_absent", slog.LevelWarn
		}
		if decision := s.fanoutShardRead[index].Failure(); decision.Emit {
			jobLogger.Log(
				context.Background(), level, "RedisJob fanout shard read refused",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "fanout_shard_read",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for index := range s.fanoutShardRead {
		if decision := s.fanoutShardRead[index].Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob fanout shard read receipt recovered",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "fanout_shard_read",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
}
