package naws_proto

import "log/slog"

type FixedValueKind uint8

const (
	FixedValueNull FixedValueKind = iota
	FixedValueBool
	FixedValueSigned
	FixedValueChar
	FixedValueF32
	FixedValueF64
)

// FixedValue 保留单一primitive种类及原始位；零值是显式null，不能冒充缺失primitive的缺省值。
type FixedValue struct {
	kind FixedValueKind
	bits uint64
}

// NewFixedBool 业务作用：建立明确布尔种类，不允许整数或任意非零字节替代协议布尔。
// 参数说明：
// - value：原布尔业务值。
// 返回：唯一0或1位表示的布尔值，与显式null区分。
func NewFixedBool(value bool) FixedValue {
	bits := uint64(0)
	if value {
		bits = 1
	}
	return FixedValue{
		kind: FixedValueBool,
		bits: bits,
	}
}

// NewFixedSigned 业务作用：保留完整i64整数，延迟到原字段边界检查窄类型范围，不经过浮点中间值。
// 参数说明：
// - value：完整有符号业务整数。
// 返回：整数种类及二进制补码原始位，编码为i8/i16/i32时仍须通过范围门禁。
func NewFixedSigned(value int64) FixedValue {
	return FixedValue{
		kind: FixedValueSigned,
		bits: uint64(value),
	}
}

// NewFixedChar 业务作用：保留协议定义的单个UTF16码元，不把它扩大为任意Unicode字符串。
// 参数说明：
// - value：原16位码元，包括二进制协议允许的surrogate码元。
// 返回：明确char种类，不执行UTF8或JSON转换。
func NewFixedChar(value uint16) FixedValue {
	return FixedValue{
		kind: FixedValueChar,
		bits: uint64(value),
	}
}

// NewFixedF32Bits 业务作用：保留32位浮点的完整线协议表示，避免NaN、负零或Infinity在转换中丢失。
// 参数说明：
// - bits：原IEEE754位模式，不是经float64转换的业务数值。
// 返回：明确F32种类，FAST_FIXED不归一化NaN。
func NewFixedF32Bits(bits uint32) FixedValue {
	return FixedValue{
		kind: FixedValueF32,
		bits: uint64(bits),
	}
}

// NewFixedF64Bits 业务作用：保留64位浮点的完整线协议表示，不通过JSON数字重建原始位。
// 参数说明：
// - bits：原IEEE754位模式。
// 返回：明确F64种类，包含原NaN负载和符号位。
func NewFixedF64Bits(bits uint64) FixedValue {
	return FixedValue{
		kind: FixedValueF64,
		bits: bits,
	}
}

// Kind 业务作用：显式区分原primitive种类和null，供宿主按既定schema消费已解码值。
// 参数说明: 无。
// 返回：原值种类，不隐式转换或读取业务内容。
func (v FixedValue) Kind() FixedValueKind {
	return v.kind
}

// Bool 业务作用：只从原布尔种类读取业务值，拒绝把整数、null或其它位模式当作真假。
// 参数说明: 无。
// 返回：原布尔值；种类不符固定拒绝。
func (v FixedValue) Bool() (bool, error) {
	if v.kind != FixedValueBool || v.bits > 1 {
		return false, ErrFixedValue
	}
	return v.bits == 1, nil
}

// Int64 业务作用：只读取原完整有符号整数，不因调用方目标较窄而静默截断。
// 参数说明: 无。
// 返回：原i64；其它种类固定拒绝。
func (v FixedValue) Int64() (int64, error) {
	if v.kind != FixedValueSigned {
		return 0, ErrFixedValue
	}
	return int64(v.bits), nil
}

// Char 业务作用：显式读取原UTF16码元，不执行可能替换surrogate的字符串转换。
// 参数说明: 无。
// 返回：原16位码元；其它种类固定拒绝。
func (v FixedValue) Char() (uint16, error) {
	if v.kind != FixedValueChar {
		return 0, ErrFixedValue
	}
	return uint16(v.bits), nil
}

// Float32Bits 业务作用：向宿主交付原32位浮点表示，保持NaN负载及负零语义。
// 参数说明: 无。
// 返回：原IEEE754位；其它种类固定拒绝。
func (v FixedValue) Float32Bits() (uint32, error) {
	if v.kind != FixedValueF32 {
		return 0, ErrFixedValue
	}
	return uint32(v.bits), nil
}

// Float64Bits 业务作用：向宿主交付原64位浮点表示，不通过数值比较折叠不同位模式。
// 参数说明: 无。
// 返回：原IEEE754位；其它种类固定拒绝。
func (v FixedValue) Float64Bits() (uint64, error) {
	if v.kind != FixedValueF64 {
		return 0, ErrFixedValue
	}
	return v.bits, nil
}

// fixedDefault 业务作用：为当前原字段构造缺失primitive的规定零值，避免复用上一条消息残留数据。
// 参数说明：
// - kind：原计划已经验证的定宽类型。
// 返回：正确种类的零或false，未知种类为null并由后续门禁拒绝。
func fixedDefault(kind FixedKind) FixedValue {
	switch kind {
	case FixedBool:
		return NewFixedBool(false)
	case FixedI8, FixedI16, FixedI32, FixedI64:
		return NewFixedSigned(0)
	case FixedChar:
		return NewFixedChar(0)
	case FixedF32:
		return NewFixedF32Bits(0)
	case FixedF64:
		return NewFixedF64Bits(0)
	default:
		return FixedValue{}
	}
}

// fixedMatches 业务作用：在写出任何字节前验证原种类和目标整数范围，拒绝隐式数值转换与窄化回绕。
// 参数说明：
// - kind：原目标字段类型。
// - value：当前明确类型的原业务值。
// 返回：种类及范围完全符合时true，null、类型替代或整数越界均false。
func fixedMatches(kind FixedKind, value FixedValue) bool {
	if kind == FixedBool {
		return value.kind == FixedValueBool && value.bits <= 1
	}
	if kind == FixedChar {
		return value.kind == FixedValueChar
	}
	if kind == FixedF32 {
		return value.kind == FixedValueF32
	}
	if kind == FixedF64 {
		return value.kind == FixedValueF64
	}
	if value.kind != FixedValueSigned {
		return false
	}
	number := int64(value.bits)
	switch kind {
	case FixedI8:
		return number >= -128 && number <= 127
	case FixedI16:
		return number >= -32768 && number <= 32767
	case FixedI32:
		return number >= -2147483648 && number <= 2147483647
	case FixedI64:
		return true
	default:
		return false
	}
}

// String 业务作用：默认格式化不展开原业务整数、浮点位或字符。
// 参数说明: 无。
// 返回：固定类型摘要。
func (v FixedValue) String() string {
	return "naws_proto.FixedValue"
}

// GoString 业务作用：详细格式化同样保护原primitive内容。
// 参数说明: 无。
// 返回：固定类型摘要。
func (v FixedValue) GoString() string {
	return v.String()
}

// LogValue 业务作用：结构化日志不隐式读取原业务标量或NaN负载。
// 参数说明: 无。
// 返回：固定摘要。
func (v FixedValue) LogValue() slog.Value {
	return slog.StringValue(v.String())
}
