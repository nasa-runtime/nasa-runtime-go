package naaudit

import (
	"sort"
	"strconv"
)

// appendAuditString 业务作用：按JSON字符串规则转义已验证UTF8，保留HTML与Unicode分隔字符的原编码并在追加前核对正文上限。
// 参数说明：
// - dst：本次正文已编码的有限前缀。
// - value：经过字段字节、UTF8及NUL核验的原文本。
// 返回：包含引号的编码前缀；需要超过1MiB时ErrCapacity，不部分交付审计正文。
func appendAuditString(dst []byte, value string) ([]byte, error) {
	needed := len(value) + 2
	for i := 0; i < len(value); i++ {
		switch value[i] {
		case '"', '\\', '\b', '\f', '\n', '\r', '\t':
			needed++
		default:
			if value[i] < 0x20 {
				needed += 5
			}
		}
	}
	if needed > MaxPayloadBytes-len(dst) {
		return nil, ErrCapacity
	}
	dst = append(dst, '"')
	const hex = "0123456789abcdef"
	for i := 0; i < len(value); i++ {
		b := value[i]
		switch b {
		case '"', '\\':
			dst = append(dst, '\\', b)
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\f':
			dst = append(dst, '\\', 'f')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		default:
			if b < 0x20 {
				dst = append(dst, '\\', 'u', '0', '0', hex[b>>4], hex[b&15])
			} else {
				dst = append(dst, b)
			}
		}
	}
	return append(dst, '"'), nil
}

// encodeAudit 业务作用：将完整事实编码为固定字段顺序、字节有界且无丢失uint64时刻的审计正文。
// 参数说明：
// - config：已经通过字段及集合预算核验的冻结声明。
// 返回：actor/action/resource/outcome/occurred_at_millis/context顺序的JSON；容量失败不交付空正文替代品。
func encodeAudit(config AuditEventConfig) ([]byte, error) {
	out := make([]byte, 0, 256)
	for i, field := range []struct {
		name  string
		value string
	}{
		{
			name:  "actor",
			value: config.Actor,
		},
		{
			name:  "action",
			value: config.Action,
		},
		{
			name:  "resource",
			value: config.Resource,
		},
	} {
		if i == 0 {
			out = append(out, '{')
		} else {
			out = append(out, ',')
		}
		out = append(out, '"')
		out = append(out, field.name...)
		out = append(out, '"', ':')
		var err error
		out, err = appendAuditString(out, field.value)
		if err != nil {
			return nil, err
		}
	}
	out = append(out, `,"outcome":`...)
	if config.Outcome == Success {
		out = append(out, `"success"`...)
	} else {
		out = append(out, `"failure"`...)
	}
	out = append(out, `,"occurred_at_millis":`...)
	out = strconv.AppendUint(out, config.OccurredAtMillis, 10)
	out = append(out, `,"context":{`...)
	keys := make([]string, 0, len(config.Context))
	for key := range config.Context {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for i, key := range keys {
		if i > 0 {
			out = append(out, ',')
		}
		var err error
		out, err = appendAuditString(out, key)
		if err != nil {
			return nil, err
		}
		out = append(out, ':')
		out, err = appendAuditString(out, config.Context[key])
		if err != nil {
			return nil, err
		}
	}
	if len(out) > MaxPayloadBytes-2 {
		return nil, ErrCapacity
	}
	return append(out, '}', '}'), nil
}
