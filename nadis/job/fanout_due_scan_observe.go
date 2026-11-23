package job

import (
	"context"
	"log/slog"
)

// observeFanoutDueScan 业务作用：用固定有界分类记录扫描拒绝和恢复，不让正常候选轮次成为逐条业务日志。
// 参数说明：
// - err：扫描读取、原布局或记录解释的固定结果；nil表示本次所选索引已完整验证。
// 返回：锁外有限事件，不包含桶、namespace、成员、期限或底层错误，不宣称持久推进成功。
func (s *layoutState) observeFanoutDueScan(err error) {
	if err != nil {
		index, reason, level := 0, "unavailable", slog.LevelError
		switch err {
		case ErrLayoutContext:
			return
		case ErrFanoutDueScanRecord:
			index, reason = 1, "record_invalid"
		case ErrLayoutMismatch:
			index, reason = 2, "layout_mismatch"
		case ErrLayoutUnconfirmed:
			index, reason, level = 3, "layout_absent", slog.LevelWarn
		}
		if d := s.fanoutDueScan[index].Failure(); d.Emit {
			jobLogger.Log(context.Background(), level, "RedisJob fanout index scan refused", "source_id", s.source.id, "layout_id", s.id, "operation", "fanout_due_scan", "reason", reason, "suppressed", d.Suppressed, "event_sequence", d.Sequence)
		}
		return
	}
	for index := range s.fanoutDueScan {
		if d := s.fanoutDueScan[index].Recovery(); d.Emit {
			jobLogger.Info("RedisJob fanout index scan recovered", "source_id", s.source.id, "layout_id", s.id, "operation", "fanout_due_scan", "suppressed", d.Suppressed, "event_sequence", d.Sequence)
		}
	}
}
