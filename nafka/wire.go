package nafka

import (
	"errors"
	"unicode/utf8"

	proto "nasa/naws-proto"
)

const (
	HeaderPayloadCodec = "X-Nasa-Payload-Codec"
	HeaderPayloadMode  = "X-Nasa-Payload-Mode"
	CodecProtocolBytes = "protocol-bytes"
)

var (
	ErrWireHeader    = errors.New("Kafka route headers are invalid")
	ErrPayloadFormat = errors.New("Kafka route payload format does not match")
)

// PayloadKind 是业务在路由注册时选定的正文编码类别。
type PayloadKind uint8

const (
	PayloadRaw PayloadKind = iota + 1
	PayloadJSON
	PayloadProtocolBytes
)

// PayloadFormat 是业务预先确定的编码，只有 ProtocolBytes 路由使用 Mode。
type PayloadFormat struct {
	Kind PayloadKind
	Mode proto.Mode
}

// WireRoute 保留从 Kafka 保留头中验证出的事件和正文声明。
type WireRoute struct {
	event   string
	proto   bool
	mode    string
	hasMode bool
}

// ParseWireRoute 业务作用：从 Kafka 记录提取可路由的事件和正文声明，拒绝有歧义的保留头。
// 参数说明：
// - headers：原始有序 Kafka 头；普通业务头及其重复项不参与解释。
// 返回：独立的已验证声明，缺失事件使用 DefaultEvent；重复、null、非法 UTF-8 及未知 codec 返回 ErrWireHeader。
func ParseWireRoute(headers []Header) (WireRoute, error) {
	var values [3][]byte
	for _, header := range headers {
		var field int
		switch header.Name {
		case HeaderEvent:
			field = 0
		case HeaderPayloadCodec:
			field = 1
		case HeaderPayloadMode:
			field = 2
		default:
			continue
		}
		// 同一记录的框架声明必须唯一，不能由后到头部替换已经出现的事件或编码。
		if values[field] != nil || header.Value == nil || !utf8.Valid(header.Value) {
			return WireRoute{}, ErrWireHeader
		}
		values[field] = header.Value
	}
	event := DefaultEvent
	if values[0] != nil {
		event = string(values[0])
	}
	if blankEvent(event) || values[1] != nil && string(values[1]) != CodecProtocolBytes {
		return WireRoute{}, ErrWireHeader
	}
	var mode string
	// 过长模式只能是不匹配声明；保留其显式出现的事实即可。
	if len(values[2]) <= len("BITPACK_TLV") {
		mode = string(values[2])
	}
	return WireRoute{
		event:   event,
		proto:   values[1] != nil,
		mode:    mode,
		hasMode: values[2] != nil,
	}, nil
}

// Event 业务作用：为业务路由提供已经校验的精确事件名称。
// 参数说明: 无。
// 返回：解析出的事件原文；未解析的零值返回空名称。
func (r WireRoute) Event() string {
	return r.event
}

// Validate 业务作用：在执行解码前检查线路声明是否符合业务预先选定的正文编码。
// 参数说明：
// - expected：业务配置中固定的类别和 ProtocolBytes 模式。
// 返回：声明匹配时成功，模式不一致或声明未初始化时返回 ErrPayloadFormat。
func (r WireRoute) Validate(expected PayloadFormat) error {
	if r.event == "" {
		return ErrPayloadFormat
	}
	// 固定业务模式只接受兼容声明；保留头提供核对证据，不能由消息自行选择解码路径。
	switch expected.Kind {
	case PayloadRaw:
		if expected.Mode == 0 && !r.proto && (!r.hasMode || r.mode == "raw") {
			return nil
		}
	case PayloadJSON:
		if expected.Mode == 0 && !r.proto && !r.hasMode {
			return nil
		}
	case PayloadProtocolBytes:
		mode := wireModeName(expected.Mode)
		if mode != "" && r.proto && (!r.hasMode || equalASCIIFold(r.mode, mode)) {
			return nil
		}
	}
	return ErrPayloadFormat
}

// wireModeName 业务作用：将业务冻结的 ProtocolBytes 模式映射为 Kafka 头部中的固定名称。
// 参数说明：
// - mode：已经声明的正文编码模式。
// 返回：固定的大写模式名称；未知模式返回空字符串。
func wireModeName(mode proto.Mode) string {
	switch mode {
	case proto.JsonBytes:
		return "JSON_BYTES"
	case proto.VarintTlv:
		return "VARINT_TLV"
	case proto.BitpackTlv:
		return "BITPACK_TLV"
	case proto.FastFixed:
		return "FAST_FIXED"
	default:
		return ""
	}
}

// equalASCIIFold 业务作用：按 Kafka 线路规则核对 ASCII 大小写，不将其它 Unicode 字符当成框架名称。
// 参数说明：
// - actual：Kafka 头部中的原始文本。
// - canonical：协议规定的固定 ASCII 文本。
// 返回：文本仅有 ASCII 大小写差异或完全相同时为 true。
func equalASCIIFold(actual, canonical string) bool {
	if len(actual) != len(canonical) {
		return false
	}
	for i := range len(actual) {
		first, second := actual[i], canonical[i]
		if first >= 'a' && first <= 'z' {
			first -= 'a' - 'A'
		}
		if second >= 'a' && second <= 'z' {
			second -= 'a' - 'A'
		}
		if first != second {
			return false
		}
	}
	return true
}
