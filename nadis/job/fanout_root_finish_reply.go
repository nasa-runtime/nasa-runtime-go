package job

import "log/slog"

// parseFanoutRootFinishReply 业务作用：只采用与本次桶结果相符且时间、事件和串行交接自洽的普通根回执。
// 参数说明：
// - raw：原普通槽命令响应。
// - terminal：写入前刚核验的桶结果。
// - expected：普通根状态及业务结果映射。
// - retention：本次使用的普通 Run 保留毫秒。
// 返回：完整首次完成、原结果只读采用或确定拒绝。未知形状或无法核对的已发送结局返回 Unknown。
func parseFanoutRootFinishReply(raw any, terminal *FanoutTerminalRecord, expected fanoutOrdinaryOutcome, retention int64) (*FanoutRootFinishResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return nil, ErrFanoutRootFinishUnknown
	}
	code, ok := fields[0].(string)
	if !ok || len(code) > 24 {
		return nil, ErrFanoutRootFinishUnknown
	}
	if len(fields) == 1 {
		switch code {
		case "STALE", "STATE_MISMATCH", "STORAGE_MISMATCH", "CLOCK_MISMATCH", "LIMIT", "RETENTION_LIMIT", "FENCING_REGRESSION", "INTENT_MISMATCH":
			return &FanoutRootFinishResult{description: FanoutRootFinishDescription{Code: code}}, ErrFanoutRootFinishRejected
		}
	}
	if len(fields) != 10 || code != "OK" && code != "ADOPTED" && code != "ALREADY_COMPLETED" {
		return nil, ErrFanoutRootFinishUnknown
	}
	state, err := expected.state.WireName()
	if err != nil || fields[1] != state || fields[2] != expected.resultCode {
		return nil, ErrFanoutRootFinishUnknown
	}
	var numbers [4]int64
	for i, index := range [...]int{3, 4, 5, 8} {
		numbers[i], err = fanoutDueNumber(fields[index])
		if err != nil {
			return nil, ErrFanoutRootFinishUnknown
		}
	}
	finished, expiry, now, count := numbers[0], numbers[1], numbers[2], numbers[3]
	if finished <= 0 || now < finished || finished > MaxPersistentInteger-retention || expiry != finished+retention || count > 100 {
		return nil, ErrFanoutRootFinishUnknown
	}
	event, isEvent := fields[6].(string)
	next, isNext := fields[7].(string)
	reaping := fields[9] == "1"
	if !isEvent || !isNext || fields[9] != "0" && !reaping || next != "" && !canonicalRunID(next) {
		return nil, ErrFanoutRootFinishUnknown
	}
	if (code == "ALREADY_COMPLETED" && event != "") || (code != "ALREADY_COMPLETED" && !manualFireStreamID(event)) ||
		(code != "OK" && (next != "" || count != 0 || reaping)) ||
		(code == "OK" && (finished != now || next != "" && count == 0 || reaping && (next != "" || count != 100))) {
		return nil, ErrFanoutRootFinishUnknown
	}
	return &FanoutRootFinishResult{
		terminal: terminal,
		description: FanoutRootFinishDescription{
			Code:         code,
			State:        expected.state,
			ResultCode:   expected.resultCode,
			FinishedAt:   finished,
			ExpireAt:     expiry,
			RedisNow:     now,
			CompletionID: event,
			NextRunID:    next,
			HandoffCount: int32(count),
			Reaping:      reaping,
		},
	}, nil
}

// Description 业务作用：显式交付同次普通根结果和实际后继交接状态。
// 参数说明: 无。
// 返回：独立值副本；空句柄拒绝。只读采用不重新发布后继且无新的交接结果。
func (r *FanoutRootFinishResult) Description() (FanoutRootFinishDescription, error) {
	if r == nil || r.description.Code == "" || r.description.State != 0 && r.terminal == nil {
		return FanoutRootFinishDescription{}, ErrFanoutRootFinishInput
	}
	return r.description, nil
}

// String 业务作用：格式化时隐藏普通根和后继的持久坐标。
// 参数说明: 无。
// 返回：固定类别字符串。
func (r FanoutRootFinishResult) String() string {
	return "job.FanoutRootFinishResult"
}

// GoString 业务作用：详细格式化时同样保护回填结果中的根和后继标识。
// 参数说明: 无。
// 返回：固定类别字符串，不读取或改变持久证据。
func (r FanoutRootFinishResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式展开普通根完成及后继坐标。
// 参数说明: 无。
// 返回：固定字符串属性。
func (r FanoutRootFinishResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}

// observeFanoutRootFinish 业务作用：以固定、限频的类别报告回填故障与恢复，诊断不暴露业务结果内容。
// 参数说明：
// - err：同一次回填的固定结果，nil 表示回执完整。
// 返回：无。保留真实控制责任到日志退出，不重试或补写事件。
func (s *runtimeProfileState) observeFanoutRootFinish(err error) {
	if err == nil {
		for i := range s.fanoutRootFinish {
			if d := s.fanoutRootFinish[i].Recovery(); d.Emit {
				jobLogger.Info("RedisJob fanout ordinary root finish recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_root_finish", "event_sequence", d.Sequence, "suppressed", d.Suppressed)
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
	case ErrFanoutRootFinishRejected:
		index, reason = 2, "refused"
	case ErrFanoutRootFinishUnknown:
		index, reason = 3, "unknown"
	}
	if d := s.fanoutRootFinish[index].Failure(); d.Emit {
		jobLogger.Warn("RedisJob fanout ordinary root finish refused or pending", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_root_finish", "reason", reason, "event_sequence", d.Sequence, "suppressed", d.Suppressed)
	}
}
