// Package natelemetry 提供 W3C 追踪上下文及显式进程内传播。
package natelemetry

import (
	"crypto/rand"
	"encoding/hex"
)

const (
	TraceparentHeader = "Traceparent"
	TraceIDHeader     = "Trace-Id"
	TraceparentBytes  = 55
	sampledFlag       = byte(1)
)

// TraceContext 持有同一链路的追踪 ID、当前传播用跨度 ID 及完整标志字节。
type TraceContext struct {
	traceID [16]byte
	spanID  [8]byte
	flags   byte
}

// NewTraceContext 业务作用：从协议字段建立不可变上下文，保留所有追踪标志位。
// 参数说明：
// - traceID：链路的十六字节身份。
// - spanID：当前跨度的八字节传播身份。
// - flags：完整标志字节，最低位是上游采样决定。
// 返回：两个 ID 均非零时交付上下文，否则返回零值与 false。
func NewTraceContext(traceID [16]byte, spanID [8]byte, flags byte) (TraceContext, bool) {
	current := TraceContext{
		traceID: traceID,
		spanID:  spanID,
		flags:   flags,
	}
	if !current.Valid() {
		return TraceContext{}, false
	}
	return current, true
}

// ParseTraceparent 业务作用：从入站 W3C 版本 00 头部取得原链路身份和采样指示。
// 参数说明：
// - header：原始单个 traceparent 字段，不去除任何前后空白。
// 返回：固定宽度的小写十六进制、分隔符和非零身份均正确时交付上下文，其它布局返回 false。
func ParseTraceparent(header string) (TraceContext, bool) {
	// 先限制原布局，再解析字段，未来版本或拼接了多个值的头部不能被当作有效的当前版本。
	if len(header) != TraceparentBytes || header[:3] != "00-" || header[35] != '-' || header[52] != '-' {
		return TraceContext{}, false
	}
	var trace [16]byte
	var span [8]byte
	var flags [1]byte
	if !decodeLowerHex(trace[:], header[3:35]) || !decodeLowerHex(span[:], header[36:52]) || !decodeLowerHex(flags[:], header[53:55]) {
		return TraceContext{}, false
	}
	return NewTraceContext(trace, span, flags[0])
}

// decodeLowerHex 业务作用：将固定传播字段解码为原字节，拒绝被宽松十六进制解析接纳的大写形式。
// 参数说明：
// - target：由原字段固定宽度确定的接收缓冲。
// - field：待解码的协议小写十六进制字段。
// 返回：所有字符及解码有效时为真，调用方不得在失败后使用缓冲里的部分字节。
func decodeLowerHex(target []byte, field string) bool {
	for index := range len(field) {
		b := field[index]
		if !(b >= '0' && b <= '9' || b >= 'a' && b <= 'f') {
			return false
		}
	}
	_, err := hex.Decode(target, []byte(field))
	return err == nil
}

// NewRoot 业务作用：为未继承上游身份的请求建立使用本地采样决定的新链路。
// 参数说明：
// - sampled：由宿主采样器决定的新根采样位，纯传播入口传 false。
// 返回：独立随机且非零的两个 ID，只设置采样位，无导出副作用。
func NewRoot(sampled bool) TraceContext {
	var trace [16]byte
	for trace == [16]byte{} {
		_, _ = rand.Read(trace[:])
	}
	current := TraceContext{
		traceID: trace,
		spanID:  RandomSpanID(),
	}
	if sampled {
		current.flags = sampledFlag
	}
	return current
}

// RandomSpanID 业务作用：为同一链路上的独立服务或内部步骤提供新的跨度身份。
// 参数说明: 无。
// 返回：系统密码随机源生成的非零八字节 ID。
func RandomSpanID() [8]byte {
	var span [8]byte
	for span == [8]byte{} {
		_, _ = rand.Read(span[:])
	}
	return span
}

// Child 业务作用：派生同一链路的子跨度，继承上游原样的完整追踪标志。
// 参数说明：
// - spanID：新子跨度的非零身份，通常由 RandomSpanID 生成。
// 返回：合法原上下文和子 ID 产生同一 trace-id 的新上下文，无效输入不交付传播身份。
func (t TraceContext) Child(spanID [8]byte) (TraceContext, bool) {
	if !t.Valid() {
		return TraceContext{}, false
	}
	return NewTraceContext(t.traceID, spanID, t.flags)
}

// Valid 业务作用：区分有效的传播身份与用于清除传播的零值。
// 参数说明: 无。
// 返回：两个原 ID 均非零时为真。
func (t TraceContext) Valid() bool {
	return t.traceID != [16]byte{} && t.spanID != [8]byte{}
}

// Traceparent 业务作用：输出可以直接交给 HTTP 或消息头的版本 00 传播文本。
// 参数说明: 无。
// 返回：有效身份编码为固定宽度小写字段，零值返回空串。
func (t TraceContext) Traceparent() string {
	if !t.Valid() {
		return ""
	}
	var header [TraceparentBytes]byte
	copy(header[:3], "00-")
	hex.Encode(header[3:35], t.traceID[:])
	header[35] = '-'
	hex.Encode(header[36:52], t.spanID[:])
	header[52] = '-'
	hex.Encode(header[53:55], []byte{t.flags})
	return string(header[:])
}

// TraceIDHex 业务作用：提供可用于响应头、日志或 OTLP 的链路关联身份。
// 参数说明: 无。
// 返回：有效 ID 的宽度为 32 的小写十六进制，零值返回空串。
func (t TraceContext) TraceIDHex() string {
	if !t.Valid() {
		return ""
	}
	return hex.EncodeToString(t.traceID[:])
}

// SpanIDHex 业务作用：提供当前传播跨度的关联身份，供下游记录父跨度。
// 参数说明: 无。
// 返回：有效 ID 的宽度为 16 的小写十六进制，零值返回空串。
func (t TraceContext) SpanIDHex() string {
	if !t.Valid() {
		return ""
	}
	return hex.EncodeToString(t.spanID[:])
}

// Flags 业务作用：交付当前链路的完整原始标志，保留未来字段和上游决定。
// 参数说明: 无。
// 返回：当前上下文携带的原标志字节。
func (t TraceContext) Flags() byte {
	return t.flags
}

// Sampled 业务作用：只用标准最低位决定当前链路是否应记录跨度。
// 参数说明: 无。
// 返回：传播有效且最低位为 1 时为真。
func (t TraceContext) Sampled() bool {
	return t.Valid() && t.flags&sampledFlag != 0
}
