package job

import "strconv"

type fanoutRootCancelReplyExpectation struct {
	state            State
	resultCode       string
	runID            string
	bucketFinishedAt int64
}

// parseFanoutRootCancelDescription 业务作用：整体解释普通根取消完成与有界交接的共同回执，不把某种桶证明结构混入普通结果规则。
// 参数说明：
// - raw：一次真实普通根调用的完整回执，不调用任意对象方法。
// - expected：真实私有请求派生的普通状态、结果、原根身份及桶完成下界，不携带或伪造其它证明。
// - config：原完整运行参数，限定Run保留期及跨槽漂移。
// - bucketNow：本次实际桶终态复验时刻。
// - proofWindow：桶复验开始时原上下文的剩余毫秒预算，不延长两阶段调用。
// 返回：完整结果或仅Code的确定拒绝；未知、畸形、期限、交接及因果时刻不成立整体Unknown，没有私有完成确认。
func parseFanoutRootCancelDescription(raw any, expected fanoutRootCancelReplyExpectation, config RuntimeConfig, bucketNow, proofWindow int64) (*FanoutRootCancelResultDescription, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 12 {
		return nil, ErrFanoutRootCancelUnknown
	}
	name, ok := fields[0].(string)
	if !ok || len(name) > 32 {
		return nil, ErrFanoutRootCancelUnknown
	}
	code, err := ParseFanoutRootCancelCode(name)
	if err != nil || code == FanoutRootCancelBucketRejected {
		return nil, ErrFanoutRootCancelUnknown
	}
	if code != FanoutRootCancelOK && code != FanoutRootCancelAdopted {
		if len(fields) != 1 {
			return nil, ErrFanoutRootCancelUnknown
		}
		return &FanoutRootCancelResultDescription{Code: code}, ErrFanoutRootCancelRejected
	}
	if len(fields) != 8 && len(fields) != 12 {
		return nil, ErrFanoutRootCancelUnknown
	}
	state, _ := expected.state.WireName()
	if fields[1] != state || fields[7] != expected.resultCode {
		return nil, ErrFanoutRootCancelUnknown
	}
	wake := int64(-1)
	var processed, cancelled int64
	opened, delegated := "", false
	if len(fields) == 8 {
		if fields[3] != "-1" {
			return nil, ErrFanoutRootCancelUnknown
		}
	} else {
		for offset, target := range []*int64{&processed, &cancelled} {
			text, valid := fields[8+offset].(string)
			if !valid {
				return nil, ErrFanoutRootCancelUnknown
			}
			value, parseErr := runRecordInteger(text)
			if parseErr != nil {
				return nil, ErrFanoutRootCancelUnknown
			}
			*target = value
		}
		var valid bool
		opened, valid = fields[10].(string)
		if !valid || opened != "" && (!canonicalRunID(opened) || opened == expected.runID) || processed < 1 || processed > 100 || cancelled > processed {
			return nil, ErrFanoutRootCancelUnknown
		}
		if fields[11] != "0" && fields[11] != "1" {
			return nil, ErrFanoutRootCancelUnknown
		}
		delegated = fields[11] == "1"
		if opened != "" {
			wake = 0
			if cancelled == processed || delegated {
				return nil, ErrFanoutRootCancelUnknown
			}
		}
		if delegated && (processed != 100 || opened != "") || fields[3] != strconv.FormatInt(wake, 10) {
			return nil, ErrFanoutRootCancelUnknown
		}
	}
	event, ok := fields[5].(string)
	if !ok || !manualFireStreamID(event) {
		return nil, ErrFanoutRootCancelUnknown
	}
	var values [8]int64
	for _, index := range []int{2, 4, 6} {
		text, ok := fields[index].(string)
		if !ok || text == "" {
			return nil, ErrFanoutRootCancelUnknown
		}
		values[index], err = runRecordInteger(text)
		if err != nil {
			return nil, ErrFanoutRootCancelUnknown
		}
	}
	if values[2] <= 0 || values[6] < values[2] ||
		config.RunRetentionMillis > MaxPersistentInteger-values[2] ||
		values[4] != values[2]+config.RunRetentionMillis ||
		bucketNow > values[6] && bucketNow-values[6] > config.ClockDriftAllowanceMillis ||
		values[6] > bucketNow && values[6]-bucketNow > config.ClockDriftAllowanceMillis+proofWindow ||
		expected.bucketFinishedAt > values[2] && expected.bucketFinishedAt-values[2] > config.ClockDriftAllowanceMillis {
		return nil, ErrFanoutRootCancelUnknown
	}
	return &FanoutRootCancelResultDescription{
		Code:                code,
		State:               expected.state,
		ResultCode:          expected.resultCode,
		FinishedAt:          values[2],
		ExpireAt:            values[4],
		CompletionID:        event,
		RedisNow:            values[6],
		WakeDelayMillis:     wake,
		ProcessedQueuedRuns: processed,
		CancelledQueuedRuns: cancelled,
		HandedOffRunID:      opened,
		ReapingDelegated:    delegated,
	}, nil
}
