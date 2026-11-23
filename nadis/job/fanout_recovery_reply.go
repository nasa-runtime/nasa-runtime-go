package job

// parseFanoutRecoveryReply 业务作用：只交付与原租约、恢复策略和期限一致的已确认回执。
// 参数说明：
// - raw：实际撤权命令的响应。
// - lease：原观察的控制事实与最早执行时刻。
// - expected：根据根策略与 Worker 定义冻结的下一分片状态。
// - delay：Worker 定义的重试延迟毫秒。
// - retention：桶终态的原保留期限毫秒。
// 返回：完整恢复结局、确定无写拒绝或 Unknown；矛盾回执不能成为新业务入口。
func parseFanoutRecoveryReply(raw any, lease FanoutRecoveryLeaseDescription, expected State, delay, retention int64) (FanoutRecoveryResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return FanoutRecoveryResult{}, ErrFanoutRecoveryUnknown
	}
	if len(fields) == 1 {
		switch fields[0] {
		case "STALE":
			return FanoutRecoveryResult{}, ErrFanoutRecoveryLeaseStale
		case "UNSETTLED":
			return FanoutRecoveryResult{}, ErrFanoutRecoveryUnsettled
		case "RECORD", "LIMIT", "COUNT_MISMATCH", "CLOCK_MISMATCH", "RETENTION_LIMIT":
			return FanoutRecoveryResult{}, ErrFanoutRecoveryRejected
		}
	}
	if len(fields) != 6 || fields[0] != "OK" {
		return FanoutRecoveryResult{}, ErrFanoutRecoveryUnknown
	}
	stateText, stateOK := fields[1].(string)
	rootText, rootOK := fields[4].(string)
	state, stateErr := ParseState(stateText)
	now, nowErr := fanoutDueNumber(fields[2])
	visible, visibleErr := fanoutDueNumber(fields[3])
	expiry, expiryErr := fanoutDueNumber(fields[5])
	if !stateOK || !rootOK || stateErr != nil || nowErr != nil || visibleErr != nil || expiryErr != nil || state != expected || now < lease.RedisNow ||
		state == StateReceived && (delay <= 0 || delay > MaxPersistentInteger-now || visible != now+delay) || state != StateReceived && visible != 0 {
		return FanoutRecoveryResult{}, ErrFanoutRecoveryUnknown
	}
	var root FanoutRootState
	if rootText != "" {
		root, stateErr = ParseFanoutRootState(rootText)
		if stateErr != nil || state != StateDead && state != StateCancelled ||
			(state == StateDead && root != FanoutRootFailed) || (state == StateCancelled && root != FanoutRootCancelled) ||
			retention <= 0 || retention > MaxPersistentInteger-now || expiry != now+retention {
			return FanoutRecoveryResult{}, ErrFanoutRecoveryUnknown
		}
	} else if expiry != 0 {
		return FanoutRecoveryResult{}, ErrFanoutRecoveryUnknown
	}
	return FanoutRecoveryResult{
		State:          state,
		RedisNow:       now,
		StartVisibleAt: visible,
		RootState:      root,
		ExpireAt:       expiry,
	}, nil
}

// observeFanoutRecovery 业务作用：以固定类别暴露撤权和恢复故障，避免输出旧执行者或令牌。
// 参数说明：
// - err：本次恢复的固定结局。
// 返回：无。诊断不重放原撤权或开放新的执行权。
func (s *runtimeProfileState) observeFanoutRecovery(err error) {
	if err == nil {
		for i := range s.fanoutRecovery {
			if d := s.fanoutRecovery[i].Recovery(); d.Emit {
				jobLogger.Info("RedisJob fanout recovery receipt recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_recovery", "event_sequence", d.Sequence, "suppressed", d.Suppressed)
			}
		}
		return
	}
	index, reason := 0, "verification"
	switch err {
	case ErrLayoutContext, ErrFanoutRecoveryClosed, ErrFanoutRecoveryLeaseStale:
		return
	case ErrSourceBusy:
		index, reason = 1, "source_busy"
	case ErrFanoutRecoveryRejected:
		index, reason = 2, "record_invalid"
	case ErrFanoutRecoveryUnknown, ErrFanoutRecoveryUnsettled:
		index, reason = 3, "unsettled"
	}
	if d := s.fanoutRecovery[index].Failure(); d.Emit {
		jobLogger.Warn("RedisJob fanout recovery refused or pending", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_recovery", "reason", reason, "event_sequence", d.Sequence, "suppressed", d.Suppressed)
	}
}
