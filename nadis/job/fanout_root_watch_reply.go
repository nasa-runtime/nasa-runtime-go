package job

import "strconv"

// parseFanoutRootWatchReply 业务作用：整体核对与同一根身份和到期候选绑定的持久观察回执。
// 参数说明：
// - raw：原同槽脚本的单次响应。
// - root：发送前复验的根定位，缺席时为空。
// - entry：原快照中的精确根和到期分数。
// - observedAt：原索引快照的 Redis 时刻。
// - interval：冻结运行参数的最大扫描间隔。
// 返回：已知观察或确定拒绝。字段缺失、未识别结果与可能写入后的矛盾进入 Unknown。
func parseFanoutRootWatchReply(raw any, root *FanoutRootRecord, entry FanoutDueRootEntry, observedAt, interval int64) (FanoutRootWatchDescription, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 12 {
		return FanoutRootWatchDescription{}, ErrFanoutRootWatchUnknown
	}
	code, ok := fields[0].(string)
	if !ok || len(code) > 24 {
		return FanoutRootWatchDescription{}, ErrFanoutRootWatchUnknown
	}
	result := FanoutRootWatchDescription{
		Code:     FanoutRootWatchCode(code),
		FanoutID: entry.FanoutID,
		DueAt:    entry.DueAt,
	}
	if len(fields) == 1 {
		switch code {
		case "STALE":
			return result, nil
		case "CLOCK_MISMATCH", "STORAGE_MISMATCH", "LIMIT":
			return result, ErrFanoutRootWatchRejected
		}
	}
	if code == "NOT_FOUND" && len(fields) == 2 {
		now, err := fanoutDueNumber(fields[1])
		if err == nil && now >= observedAt && now >= entry.DueAt {
			result.RedisNow = now
			return result, nil
		}
	}
	if (code != "OK" && code != "ADVANCE_REQUIRED") || len(fields) != 12 || root == nil {
		return FanoutRootWatchDescription{}, ErrFanoutRootWatchUnknown
	}
	v := root.description
	if fields[2] != v.RootRunID || fields[3] != strconv.FormatInt(int64(v.RootAttempt), 10) || fields[4] != v.RootJobName ||
		fields[5] != strconv.FormatUint(uint64(v.RootScheduleShard), 10) || fields[6] != v.CancelReason {
		return FanoutRootWatchDescription{}, ErrFanoutRootWatchUnknown
	}
	name, ok := fields[1].(string)
	if !ok || len(name) > 16 {
		return FanoutRootWatchDescription{}, ErrFanoutRootWatchUnknown
	}
	state, err := ParseFanoutRootState(name)
	errorType, textOK := fields[7].(string)
	if err != nil || !textOK || len(errorType) > 128 {
		return FanoutRootWatchDescription{}, ErrFanoutRootWatchUnknown
	}
	for i := range len(errorType) {
		b := errorType[i]
		if (b < 'A' || b > 'Z') && (b < '0' || b > '9') && b != '_' {
			return FanoutRootWatchDescription{}, ErrFanoutRootWatchUnknown
		}
	}
	var numbers [4]int64
	for i := range numbers {
		numbers[i], err = fanoutDueNumber(fields[8+i])
		if err != nil {
			return FanoutRootWatchDescription{}, ErrFanoutRootWatchUnknown
		}
	}
	now, next, reconciled, expiry := numbers[0], numbers[1], numbers[2], numbers[3]
	if now < observedAt || now < entry.DueAt || reconciled > now {
		return FanoutRootWatchDescription{}, ErrFanoutRootWatchUnknown
	}
	terminal := state == FanoutRootSucceeded || state == FanoutRootPartialFailed || state == FanoutRootFailed || state == FanoutRootCancelled
	cleanup := state == FanoutRootCleaning || state == FanoutRootCleaned
	if (terminal || cleanup) && (expiry <= 0 || expiry < reconciled) || !terminal && !cleanup && (expiry != 0 || reconciled != 0) {
		return FanoutRootWatchDescription{}, ErrFanoutRootWatchUnknown
	}
	if code == "ADVANCE_REQUIRED" {
		coordinate := cleanup || state == FanoutRootCreating || state == FanoutRootCancelling || state == FanoutRootCancelled && reconciled == 0
		if next != entry.DueAt || !coordinate {
			return FanoutRootWatchDescription{}, ErrFanoutRootWatchUnknown
		}
	} else if reconciled != 0 {
		if !terminal || next != expiry || expiry < reconciled {
			return FanoutRootWatchDescription{}, ErrFanoutRootWatchUnknown
		}
	} else if (!terminal && state != FanoutRootCommitted && state != FanoutRootWaitingChildren) || now > MaxPersistentInteger-interval || next != now+interval {
		return FanoutRootWatchDescription{}, ErrFanoutRootWatchUnknown
	}
	result.RedisNow, result.NextWatchAt, result.ReconciledAt, result.ExpireAt = now, next, reconciled, expiry
	result.State, result.RootRunID, result.RootAttempt = state, v.RootRunID, v.RootAttempt
	result.RootJobName, result.RootScheduleShard, result.CancelReason = v.RootJobName, v.RootScheduleShard, v.CancelReason
	result.ErrorType = errorType
	return result, nil
}

// observeFanoutRootWatch 业务作用：记录看门写入的有限拒绝和恢复事件，避免循环暴露根坐标或业务原因。
// 参数说明：
// - err：本次观察的已知分类，nil 表示结果完整。
// 返回：无。诊断在来源责任内执行，既不重试写入，也不交付权威。
func (s *runtimeProfileState) observeFanoutRootWatch(err error) {
	if err == nil {
		for i := range s.fanoutRootWatch {
			if d := s.fanoutRootWatch[i].Recovery(); d.Emit {
				jobLogger.Info("RedisJob fanout root watch recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_root_watch", "event_sequence", d.Sequence, "suppressed", d.Suppressed)
			}
		}
		return
	}
	index, reason := 0, "verification"
	switch err {
	case ErrLayoutContext:
		return
	case ErrSourceBusy:
		index, reason = 1, "source_busy"
	case ErrFanoutRootWatchRejected:
		index, reason = 2, "refused"
	case ErrFanoutRootWatchUnknown:
		index, reason = 3, "unknown"
	}
	if d := s.fanoutRootWatch[index].Failure(); d.Emit {
		jobLogger.Warn("RedisJob fanout root watch refused or pending", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_root_watch", "reason", reason, "event_sequence", d.Sequence, "suppressed", d.Suppressed)
	}
}
