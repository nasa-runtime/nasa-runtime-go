package job

import (
	"context"
	"log/slog"
)

// recoverTombstoneRetirementCapacity 业务作用：在下一次真实取得来源额度后记录容量恢复，原命令日志未退出时不提前宣称可用。
// 参数说明: 无。
// 返回：最多输出一个恢复事件，不改变删除证据或持久索引。
func (s *layoutState) recoverTombstoneRetirementCapacity() {
	if d := s.tombstoneRetirementBusy.Recovery(); d.Emit {
		jobLogger.Info("RedisJob tombstone retirement capacity recovered",
			"source_id", s.source.id,
			"layout_id", s.id,
			"operation", "tombstone_retire",
			"suppressed", d.Suppressed,
			"event_sequence", d.Sequence,
		)
	}
}

// observeTombstoneRetirement 业务作用：按固定有限原因记录到期等待、收敛等待、保护拒绝及未知副作用，索引退出不包装成Run完全回收。
// 参数说明：
// - result：完整退出或等待事实，错误时为零值。
// - err：固定失败类别，不包含凭据、任务坐标或底层错误正文。
// - changed：已经整体核对为任务缺席或快照状态变化的明确门禁，不据此解释为存储损坏。
// 返回：锁外限频日志及抑制数；正常取消不升级故障，真实成功后记录故障恢复和实际索引变化。
func (s *layoutState) observeTombstoneRetirement(result TombstoneRetirementResult, err error, changed bool) {
	if err == ErrLayoutContext || err == context.Canceled || err == context.DeadlineExceeded {
		return
	}
	switch err {
	case ErrRuntimeNodeStopped, errTombstoneSelectionRead, ErrLayoutMismatch, ErrRuntimeProfileMismatch, ErrLayoutUnconfirmed:
		return
	}
	if err == ErrSourceBusy {
		if d := s.tombstoneRetirementBusy.Failure(); d.Emit {
			jobLogger.Warn("RedisJob tombstone retirement capacity refused",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "tombstone_retire",
				"reason", "capacity",
				"suppressed", d.Suppressed,
				"event_sequence", d.Sequence,
			)
		}
		return
	}
	if err != nil || !result.Retired {
		index, reason, level := 0, "outcome_unknown", slog.LevelError
		if err == ErrTombstoneRetirementRejected {
			index, reason = 1, "retirement_rejected"
			if changed {
				index, reason, level = 4, "definition_changed", slog.LevelWarn
			}
		} else if err == nil && result.Reaping {
			index, reason, level = 3, "reaping_wait", slog.LevelWarn
		} else if err == nil {
			index, reason, level = 2, "retention_wait", slog.LevelWarn
		}
		if d := s.tombstoneRetirement[index].Failure(); d.Emit {
			jobLogger.Log(context.Background(), level, "RedisJob tombstone retirement pending",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "tombstone_retire",
				"reason", reason,
				"suppressed", d.Suppressed,
				"event_sequence", d.Sequence,
			)
		}
		return
	}
	for i := range s.tombstoneRetirement {
		if d := s.tombstoneRetirement[i].Recovery(); d.Emit {
			jobLogger.Info("RedisJob tombstone retirement receipt recovered",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "tombstone_retire",
				"suppressed", d.Suppressed,
				"event_sequence", d.Sequence,
			)
		}
	}
	if result.RemovedJob || result.RemovedSchedule {
		jobLogger.Info("RedisJob tombstone left enumeration and schedule",
			"source_id", s.source.id,
			"layout_id", s.id,
			"operation", "tombstone_retire",
			"removed_job", result.RemovedJob,
			"removed_schedule", result.RemovedSchedule,
		)
	}
}
