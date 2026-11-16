package job

import (
	"context"
	"log/slog"
)

// runDueOperation 业务作用：只用封闭索引类别选择固定日志域，业务坐标不参与日志状态分配。
// 参数说明：
// - index：内部已经核对的leases或waiting类别。
// 返回：固定事件名称，不展开任务或Run身份。
func runDueOperation(index RunDueIndex) string {
	if index == RunDueWaiting {
		return "waiting_scan"
	}
	return "leases_scan"
}

// observeRunDueScan 业务作用：按两个固定索引域记录读取、材料、布局及容量拒绝与恢复，空扫描不作为故障。
// 参数说明：
// - index：固定扫描类别。
// - err：组件固定错误或完整成功，不格式化任意底层错误。
// 返回：锁外有限事件；不记录Run、索引key或权威时刻，不因取消推断真实读取已经退出。
func (s *layoutState) observeRunDueScan(index RunDueIndex, err error) {
	slot := int(index) - 1
	if err == ErrLayoutContext {
		return
	}
	if err == ErrSourceBusy {
		if d := s.runDueScanBusy[slot].Failure(); d.Emit {
			jobLogger.Warn("RedisJob run index scan capacity refused",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", runDueOperation(index),
				"suppressed", d.Suppressed,
				"event_sequence", d.Sequence,
			)
		}
		return
	}
	if err != nil {
		reasonIndex, reason, level := 0, "unavailable", slog.LevelError
		switch err {
		case ErrRunDueScanRecord:
			reasonIndex, reason = 1, "record_invalid"
		case ErrLayoutMismatch:
			reasonIndex, reason = 2, "layout_mismatch"
		case ErrLayoutUnconfirmed:
			reasonIndex, reason, level = 3, "layout_absent", slog.LevelWarn
		}
		if d := s.runDueScan[slot][reasonIndex].Failure(); d.Emit {
			jobLogger.Log(context.Background(), level, "RedisJob run index scan refused",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", runDueOperation(index),
				"reason", reason,
				"suppressed", d.Suppressed,
				"event_sequence", d.Sequence,
			)
		}
		return
	}
	for reason := range s.runDueScan[slot] {
		if d := s.runDueScan[slot][reason].Recovery(); d.Emit {
			jobLogger.Info("RedisJob run index scan recovered",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", runDueOperation(index),
				"suppressed", d.Suppressed,
				"event_sequence", d.Sequence,
			)
		}
	}
}
