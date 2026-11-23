package job

import (
	"log/slog"
	"strconv"
)

type FanoutReadyPromotionResultDescription struct {
	Code          string
	Count         int32
	NextVisibleAt int64
}

type FanoutReadyPromotionResult struct {
	description FanoutReadyPromotionResultDescription
}

// parseFanoutReadyPromotionReply 业务作用：区分已证实的唤醒、等待、两类耗尽和拒绝，避免用畸形回执释放已授权发布的责任。
// 参数说明：
// - raw：同次 Redis 执行返回的原有界数组。
// - request：原冻结请求，验证计数、可见时刻与策略的因果边界。
// 返回：完整正常结果或已知拒绝；未知类别、额外字段以及不可能的递增或退避整体进入 Unknown。
func parseFanoutReadyPromotionReply(raw any, request *fanoutReadyPromotionRequestState) (*FanoutReadyPromotionResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) < 1 || len(fields) > 3 {
		return nil, ErrFanoutReadyPromotionUnknown
	}
	code, ok := fields[0].(string)
	if !ok || len(code) > 32 {
		return nil, ErrFanoutReadyPromotionUnknown
	}
	v := FanoutReadyPromotionResultDescription{Code: code}
	d := request.description
	strict := d.FailurePolicy == FanoutStrictSnapshot
	switch code {
	case "STALE", "STALE_ASSIGNMENT":
		if len(fields) != 1 {
			return nil, ErrFanoutReadyPromotionUnknown
		}
	case "NOT_DUE":
		if len(fields) != 2 {
			return nil, ErrFanoutReadyPromotionUnknown
		}
		visible, valid := parseReadyPromotionNumber(fields[1])
		if !valid || visible <= 0 {
			return nil, ErrFanoutReadyPromotionUnknown
		}
		v.NextVisibleAt = visible
	case "CAPACITY_EXHAUSTED", "WAKEUP_EXHAUSTED":
		if len(fields) != 2 || strict || request.reopenCapacity {
			return nil, ErrFanoutReadyPromotionUnknown
		}
		count, valid := parseReadyPromotionNumber(fields[1])
		if !valid || count != int64(d.ReadyWakeupCount) || count < int64(d.ReadyMaxWakeups) {
			return nil, ErrFanoutReadyPromotionUnknown
		}
		v.Count = int32(count)
	case "OK":
		if len(fields) != 3 || request.reopenCapacity {
			return nil, ErrFanoutReadyPromotionUnknown
		}
		count, countOK := parseReadyPromotionNumber(fields[1])
		visible, visibleOK := parseReadyPromotionNumber(fields[2])
		if !countOK || !visibleOK || count != int64(d.ReadyWakeupCount)+1 || count > 2147483647 ||
			!strict && count > int64(d.ReadyMaxWakeups) {
			return nil, ErrFanoutReadyPromotionUnknown
		}
		delay := d.MinScanIntervalMillis
		if strict && count > int64(d.ReadyMaxWakeups) {
			exponent := min(count-int64(d.ReadyMaxWakeups), 16)
			factor := int64(1) << uint(exponent)
			if delay > d.MaxScanIntervalMillis/factor {
				delay = d.MaxScanIntervalMillis
			} else {
				delay *= factor
			}
		}
		if visible <= delay || visible-d.StartVisibleAt < delay {
			return nil, ErrFanoutReadyPromotionUnknown
		}
		v.Count = int32(count)
		v.NextVisibleAt = visible
	case "DEFERRED":
		if len(fields) != 2 || strict || !request.reopenCapacity {
			return nil, ErrFanoutReadyPromotionUnknown
		}
		visible, valid := parseReadyPromotionNumber(fields[1])
		if !valid || visible-d.StartVisibleAt < d.MinScanIntervalMillis {
			return nil, ErrFanoutReadyPromotionUnknown
		}
		v.NextVisibleAt = visible
	case "LIMIT", "IDENTITY_MISMATCH", "STORAGE_MISMATCH", "CLOCK_MISMATCH", "RETENTION_LIMIT",
		"DEADLINE_EXPIRED", "INCOMPLETE", "INTENT_MISMATCH", "FENCING_REGRESSION", "ROOT_CLOSED", "STALE_OBSERVATION":
		if len(fields) != 1 {
			return nil, ErrFanoutReadyPromotionUnknown
		}
		return &FanoutReadyPromotionResult{description: v}, ErrFanoutReadyPromotionRejected
	default:
		return nil, ErrFanoutReadyPromotionUnknown
	}
	return &FanoutReadyPromotionResult{description: v}, nil
}

// parseReadyPromotionNumber 业务作用：只用规范整数解释 Redis 时刻和计数，避免截断畸形回执。
// 参数说明：
// - raw：回复中的十进制文本域。
// 返回：共同精确整数区间内的非负值及有效标记，超出边界或非规范文本返回失败。
func parseReadyPromotionNumber(raw any) (int64, bool) {
	text, ok := raw.(string)
	if !ok || len(text) == 0 || len(text) > 16 {
		return 0, false
	}
	value, err := runRecordInteger(text)
	return value, err == nil && value >= 0 && strconv.FormatInt(value, 10) == text
}

// Description 业务作用：显式交付持久唤醒或已知拒绝，供宿主调度或分开裁决耗尽。
// 参数说明: 无。
// 返回：独立值描述，Count用于已唤醒或耗尽，NextVisibleAt用于已唤醒、容量重开或未到期；空结果拒绝。
func (r *FanoutReadyPromotionResult) Description() (FanoutReadyPromotionResultDescription, error) {
	if r == nil || r.description.Code == "" {
		return FanoutReadyPromotionResultDescription{}, ErrFanoutReadyPromotionRequest
	}
	return r.description, nil
}

// String 业务作用：格式化时隐藏唤醒计数和可见坐标。
// 参数说明: 无。
// 返回：固定结果类别，不访问Redis或改变调度事实。
func (r FanoutReadyPromotionResult) String() string {
	return "job.FanoutReadyPromotionResult"
}

// GoString 业务作用：详细格式化时仍保护原持久结果。
// 参数说明: 无。
// 返回：固定结果类别，不推进唤醒或清理。
func (r FanoutReadyPromotionResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志只表示结果类别，限制业务坐标扩散。
// 参数说明: 无。
// 返回：固定类别属性，不执行Redis命令。
func (r FanoutReadyPromotionResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
