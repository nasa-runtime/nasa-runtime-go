package job

import (
	"context"
	"log/slog"
)

// observeRunRead 业务作用：以有限固定分类观察Run读取拒绝及回执恢复，正常缺席不产生逐次故障日志。
// 参数说明：
// - err：当前读取的固定错误，nil同时可表示完整记录或干净缺席。
// 返回：锁外有限事件与恢复，内容不包含运行身份、owner/token、参数、结果或底层错误正文，不宣称执行节点恢复。
func (s *layoutState) observeRunRead(err error) {
	if err != nil {
		index, reason, level := 0, "unavailable", slog.LevelError
		switch err {
		case ErrRunRecord:
			index, reason = 1, "record_invalid"
		case ErrRunRecordSource:
			index, reason = 2, "identity_mismatch"
		case ErrLayoutMismatch:
			index, reason = 3, "layout_mismatch"
		case ErrLayoutUnconfirmed:
			index, reason, level = 4, "layout_absent", slog.LevelWarn
		case ErrLayoutContext:
			return
		}
		if decision := s.runRead[index].Failure(); decision.Emit {
			jobLogger.Log(
				context.Background(), level, "RedisJob run read refused",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "run_read",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for index := range s.runRead {
		if decision := s.runRead[index].Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob run read receipt recovered",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "run_read",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
}
