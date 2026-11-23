package job

// parseFanoutCleanupReply 业务作用：只把符合原批量、游标和时间的回执公开为已完成的删除。
// 参数说明：
// - raw：执行实际删除后收到的原回执。
// - batch：本次清理的冻结范围和原始观察时刻。
// 返回：已确认进度或确定无写拒绝。回执异常时保留可能已执行的原责任。
func parseFanoutCleanupReply(raw any, batch FanoutCleanupBatchDescription) (FanoutCleanupResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return FanoutCleanupResult{}, ErrFanoutCleanupUnknown
	}
	if len(fields) == 1 {
		if refusal := fanoutCleanupRefusal(fields[0]); refusal != nil {
			return FanoutCleanupResult{}, refusal
		}
	}
	code, ok := fields[0].(string)
	if !ok || len(fields) != 4 || (code != "OK" && code != "COMPLETED") {
		return FanoutCleanupResult{}, ErrFanoutCleanupUnknown
	}
	deleted, deletedErr := fanoutDueNumber(fields[1])
	cursor, cursorErr := fanoutDueNumber(fields[2])
	now, clockErr := fanoutDueNumber(fields[3])
	if deletedErr != nil || cursorErr != nil || clockErr != nil || deleted != int64(len(batch.Members)) ||
		cursor != int64(batch.Cursor)+deleted || cursor > int64(batch.ShardTotal) || now < batch.RedisNow ||
		(code == "COMPLETED") != (cursor == int64(batch.ShardTotal)) {
		return FanoutCleanupResult{}, ErrFanoutCleanupUnknown
	}
	return FanoutCleanupResult{
		Code:       code,
		Deleted:    int32(deleted),
		NextCursor: int32(cursor),
		RedisNow:   now,
	}, nil
}

// observeFanoutCleanup 业务作用：以限频类别暴露清理未决和存储冲突，保护消息标识及原运行身份。
// 参数说明：
// - err：本次清理的固定业务结局。
// 返回：无。诊断不补写数据、不清除原未决保护。
func (s *runtimeProfileState) observeFanoutCleanup(err error) {
	if err == nil {
		for i := range s.fanoutCleanup {
			if d := s.fanoutCleanup[i].Recovery(); d.Emit {
				jobLogger.Info("RedisJob fanout cleanup receipt recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_cleanup", "event_sequence", d.Sequence, "suppressed", d.Suppressed)
			}
		}
		return
	}
	index, reason := 0, "verification"
	switch err {
	case ErrLayoutContext, ErrFanoutCleanupClosed, ErrFanoutCleanupStale, ErrFanoutCleanupNotDue, ErrFanoutCleanupNotReconciled, ErrFanoutTerminalCoordination:
		return
	case ErrSourceBusy:
		index, reason = 1, "source_busy"
	case ErrFanoutCleanupRecord:
		index, reason = 2, "record_invalid"
	case ErrFanoutCleanupUnknown, ErrFanoutCleanupUnsettled:
		index, reason = 3, "unsettled"
	}
	if d := s.fanoutCleanup[index].Failure(); d.Emit {
		jobLogger.Warn("RedisJob fanout cleanup refused or pending", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_cleanup", "reason", reason, "event_sequence", d.Sequence, "suppressed", d.Suppressed)
	}
}
