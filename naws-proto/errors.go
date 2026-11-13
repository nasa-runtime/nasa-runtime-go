// ============================================================================
// ws/proto/errors.go —— 编解码错误类型，对照 Rust ws-proto/src/io.rs 的 CodecError 枚举。
//
// Rust 用一个 enum CodecError 把所有失败原因聚成一类；Go 没有 sum type，这里用
//   ① 哨兵 error（无参变体：Truncated/VarintOverflow/.../Json）—— 可用 errors.Is 比对；
//   ② 带参错误结构体（WireTypeMismatch/TrailingBytes）—— 携带上下文，便于诊断。
// 语义、触发时机与 Rust 逐项对齐（解码端按"攻击者输入"设防）。
// ============================================================================

package naws_proto

import (
	"errors"
	"fmt"
)

// 无参错误用哨兵值表示（对照 Rust CodecError 的无字段变体）。
// 调用方可用 errors.Is(err, ErrTruncated) 之类判定。
var (
	// ErrTruncated 数据被截断（读越界）。对应 Rust CodecError::Truncated。
	ErrTruncated = errors.New("proto: truncated")
	// ErrVarintOverflow varint 超过 10 字节或第 10 字节溢出。对应 Rust CodecError::VarintOverflow。
	ErrVarintOverflow = errors.New("proto: varint overflow")
	// ErrLengthExceeds 声明长度/count 超过剩余字节（防伪造长度触发巨量分配）。对应 Rust CodecError::LengthExceeds。
	ErrLengthExceeds = errors.New("proto: length exceeds remaining")
	// ErrBadBitmap BITPACK bitmap 出现 schema 字段范围外的位。对应 Rust CodecError::BadBitmap。
	ErrBadBitmap = errors.New("proto: bad bitmap")
	// ErrUtf8 非法 UTF-8。对应 Rust CodecError::Utf8。
	ErrUtf8 = errors.New("proto: invalid utf-8")
)

// ErrUnsupported 表示请求模式不适用于当前schema；含引用字段的内置结构拒绝FAST_FIXED。
// 对应 Rust CodecError::Unsupported(&'static str)。
type ErrUnsupported struct {
	Mode string
}

// Error 业务作用：向调用者说明当前schema未提供请求模式，不触发编码降级。
// 参数说明: 无。
// 返回：包含显式Mode说明的错误文本，不改变原处理结局。
func (e *ErrUnsupported) Error() string {
	return fmt.Sprintf("proto: unsupported mode: %s", e.Mode)
}

// WireTypeMismatchError 已知 tag 的 wire type 与 schema 不符。
// 对应 Rust CodecError::WireTypeMismatch { tag, expected, actual }。
type WireTypeMismatchError struct {
	Tag      uint64
	Expected uint64
	Actual   uint64
}

// Error 业务作用：描述已知字段的wire type冲突，避免调用方把同tag的不同布局当作兼容数据。
// 参数说明: 无。
// 返回：包含原tag及期望/实际类型编号的错误文本。
func (e *WireTypeMismatchError) Error() string {
	return fmt.Sprintf("proto: wire type mismatch (tag=%d expected=%d actual=%d)",
		e.Tag, e.Expected, e.Actual)
}

// TrailingBytesError 解码后仍有未消费字节。
// 对应 Rust CodecError::TrailingBytes(usize)。
type TrailingBytesError struct {
	Remaining int
}

// Error 业务作用：明确完整对象解码后仍有未消费字节，防止调用方忽略拼接或错配的协议数据。
// 参数说明: 无。
// 返回：包含剩余字节数的错误文本，不读取原消息内容。
func (e *TrailingBytesError) Error() string {
	return fmt.Sprintf("proto: trailing bytes: %d", e.Remaining)
}

// JSONError JSON_BYTES 模式 encoding/json 编解码错误（消息文本）。
// 对应 Rust CodecError::Json(String)。
type JSONError struct {
	Msg string
}

// Error 业务作用：交付JSON编解码失败说明，保留该入口的错误分类与调用方可见上下文。
// 参数说明: 无。
// 返回：原Msg组成的JSON错误文本；其上下文由构造方控制，不构成自动脱敏诊断。
func (e *JSONError) Error() string {
	return "proto: json error: " + e.Msg
}
