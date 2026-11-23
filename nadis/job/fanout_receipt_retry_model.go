package job

import (
	"log/slog"
	"strconv"
)

type FanoutReceiptRetryResultDescription struct {
	Code           string
	Count          int32
	NextDeadlineAt int64
}

type FanoutReceiptRetryResult struct {
	description FanoutReceiptRetryResultDescription
}

// parseFanoutReceiptRetryReply 业务作用：严格解释本次回执协调事实，陈旧清理和普通耗尽不伪装为重发成功或未知写。
// 参数说明：
// - raw：同次提交的原有界回复，不调用动态对象格式化。
// - request：原冻结根策略和观察下限，限制可接受的计数及期限关系。
// 返回：完整正常事实或确定拒绝；畸形、额外字段、策略矛盾及无法完整解释的结局整体Unknown，不交部分事实。
func parseFanoutReceiptRetryReply(raw any, request *fanoutReceiptRetryRequestState) (*FanoutReceiptRetryResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 3 {
		return nil, ErrFanoutReceiptRetryUnknown
	}
	code, ok := fields[0].(string)
	if !ok || len(code) > 32 {
		return nil, ErrFanoutReceiptRetryUnknown
	}
	d := request.description
	v := FanoutReceiptRetryResultDescription{Code: code}
	if code == "STALE" || code == "STALE_ASSIGNMENT" {
		if len(fields) != 1 {
			return nil, ErrFanoutReceiptRetryUnknown
		}
		return &FanoutReceiptRetryResult{description: v}, nil
	}
	if code != "OK" && code != "NOT_DUE" && code != "RETRY_EXHAUSTED" {
		if len(fields) != 1 {
			return nil, ErrFanoutReceiptRetryUnknown
		}
		switch code {
		case "LIMIT", "IDENTITY_MISMATCH", "STORAGE_MISMATCH", "CLOCK_MISMATCH", "RETENTION_LIMIT", "DEADLINE_EXPIRED", "INCOMPLETE", "INTENT_MISMATCH", "INDEX_MISMATCH", "FENCING_REGRESSION", "ROOT_CLOSED", "STALE_OBSERVATION":
			return &FanoutReceiptRetryResult{description: v}, ErrFanoutReceiptRetryRejected
		default:
			return nil, ErrFanoutReceiptRetryUnknown
		}
	}
	want := 2
	if code == "OK" {
		want = 3
	}
	if len(fields) != want {
		return nil, ErrFanoutReceiptRetryUnknown
	}
	numbers := [2]int64{}
	for index, field := range fields[1:] {
		text, ok := field.(string)
		if !ok || len(text) == 0 || len(text) > 16 {
			return nil, ErrFanoutReceiptRetryUnknown
		}
		value, err := runRecordInteger(text)
		if err != nil || value < 0 || strconv.FormatInt(value, 10) != text {
			return nil, ErrFanoutReceiptRetryUnknown
		}
		numbers[index] = value
	}
	if code == "NOT_DUE" {
		if numbers[0] <= 0 || numbers[0] < d.ReceiptDeadlineAt ||
			d.AssignmentEpoch > 0 && numbers[0] != d.ReceiptDeadlineAt {
			return nil, ErrFanoutReceiptRetryUnknown
		}
		v.NextDeadlineAt = numbers[0]
	} else {
		if numbers[0] > 2147483647 || numbers[0] < int64(d.ReceiptRetryCount) {
			return nil, ErrFanoutReceiptRetryUnknown
		}
		if d.AssignmentEpoch > 0 {
			expected := int64(d.ReceiptRetryCount)
			if code == "OK" {
				expected++
			}
			// 改派重发以冻结次数作精确比较，响应须与同一观察的推进相符。
			if numbers[0] != expected {
				return nil, ErrFanoutReceiptRetryUnknown
			}
		}
		v.Count = int32(numbers[0])
		if code == "RETRY_EXHAUSTED" {
			if d.FailurePolicy == FanoutStrictSnapshot || v.Count < d.ReceiptMaxRetries {
				return nil, ErrFanoutReceiptRetryUnknown
			}
		} else {
			if d.FailurePolicy != FanoutStrictSnapshot && v.Count > d.ReceiptMaxRetries {
				return nil, ErrFanoutReceiptRetryUnknown
			}
			if v.Count <= d.ReceiptRetryCount || numbers[1] <= d.ReceiptDeadlineAt {
				return nil, ErrFanoutReceiptRetryUnknown
			}
			delay := d.ReceiptTimeoutMillis
			if d.FailurePolicy == FanoutStrictSnapshot && v.Count > d.ReceiptMaxRetries {
				exponent := int64(v.Count) - int64(d.ReceiptMaxRetries)
				if exponent > 16 {
					exponent = 16
				}
				scale := int64(1) << uint(exponent)
				cap := request.config.MaxScanIntervalMillis
				if delay > cap/scale {
					delay = cap
				} else {
					delay *= scale
				}
			}
			if numbers[1] <= delay || numbers[1]-d.ReceiptDeadlineAt < delay {
				return nil, ErrFanoutReceiptRetryUnknown
			}
			v.NextDeadlineAt = numbers[1]
		}
	}
	return &FanoutReceiptRetryResult{description: v}, nil
}

// Description 业务作用：显式交付本次已确认重发、未到期、耗尽或陈旧处理事实，不提供新的执行许可。
// 参数说明: 无。
// 返回：独立值描述；Count仅用于OK和RETRY_EXHAUSTED，NextDeadlineAt仅用于OK和NOT_DUE，空结果拒绝，不证明目标已接收或Handler开始。
func (r *FanoutReceiptRetryResult) Description() (FanoutReceiptRetryResultDescription, error) {
	if r == nil || r.description.Code == "" {
		return FanoutReceiptRetryResultDescription{}, ErrFanoutReceiptRetryRequest
	}
	return r.description, nil
}

// String 业务作用：默认格式化隐藏回执计数、期限和目标可关联信息。
// 参数说明: 无。
// 返回：固定结果类别，不访问Redis或解释当前执行权。
func (r FanoutReceiptRetryResult) String() string {
	return "job.FanoutReceiptRetryResult"
}

// GoString 业务作用：详细格式化也不展开原回执协调事实。
// 参数说明: 无。
// 返回：固定类别，不推进发布或清理。
func (r FanoutReceiptRetryResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式披露回执策略、计数或截止坐标。
// 参数说明: 无。
// 返回：固定类别属性，不触发任何持久动作。
func (r FanoutReceiptRetryResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
