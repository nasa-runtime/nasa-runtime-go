// ============================================================================
// ws/bridge.go —— payload 桥接(NASA opaque bytes ↔ socket.io JSON arg)。
// 对照 Rust ws/src/bridge.rs。接口用 JSON【文本片段】(string),core 无需 JSON 库依赖。
// ============================================================================

package naws

import (
	"encoding/base64"
	"fmt"
	"unicode/utf8"
)

// PayloadBridge payload 桥接:socket.io 目标出站、socket.io 客户端入站时翻译 payload。
// 对照 Rust trait PayloadBridge。Go 用 interface 替代 trait object,无需 Arc<dyn>。
type PayloadBridge interface {
	// Outbound 出站:NASA payload(opaque bytes)→ socket.io EVENT 的 arg(一段 JSON 文本)。
	Outbound(event string, payload []byte) string
	// Inbound 入站:socket.io EVENT 的 arg(JSON 文本)→ NASA payload bytes。
	Inbound(event string, argJSON string) []byte
}

// JsonPassthrough 默认桥接:payload 当 UTF-8 JSON 文本透传。
//   - 出站:payload 是合法非空 UTF-8 → 原样当 arg;空/非 UTF-8 → "null"。
//   - 入站:arg JSON 文本 → UTF-8 字节。
//
// 走二进制 payload(BITPACK/protobuf)的系统应注入 Base64Bridge 或自定义实现。
type JsonPassthrough struct{}

func (JsonPassthrough) Outbound(_ string, payload []byte) string {
	if len(payload) > 0 && utf8.Valid(payload) {
		return string(payload)
	}
	return "null"
}

func (JsonPassthrough) Inbound(_ string, argJSON string) []byte {
	return []byte(argJSON)
}

// DefaultBridge 返回默认桥接(JsonPassthrough)。对照 Rust default_bridge()。
func DefaultBridge() PayloadBridge {
	return JsonPassthrough{}
}

// Base64Bridge 二进制 payload 桥接:payload ↔ socket.io 的 base64 JSON 字符串 arg。
//   - 出站:payload 字节 → base64 → JSON 字符串字面量 "<b64>"(base64 字母表无需转义);
//   - 入站:JSON 字符串 → 取出 base64 文本 → 解码回字节(非法输入回退空)。
type Base64Bridge struct{}

func (Base64Bridge) Outbound(_ string, payload []byte) string {
	b64 := base64.StdEncoding.EncodeToString(payload)
	// base64 标准字母表(A-Za-z0-9+/=)都不是 JSON 需转义的字符,直接包引号即合法 JSON 字符串。
	return fmt.Sprintf("%q", b64)
}

func (Base64Bridge) Inbound(_ string, argJSON string) []byte {
	// arg 是 JSON 字符串字面量 → 取出内容再 base64 解码。这里只做最小解析:去掉首尾引号、
	// 还原最常见转义即可(base64 文本本身不含需转义字符,正常路径就是去引号)。
	s := unquoteJSONString(argJSON)
	out, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return nil
	}
	return out
}

// unquoteJSONString 把一个 JSON 字符串字面量还原成内容(最小实现,够 base64 用)。
// 非字符串字面量 → 原样返回。
func unquoteJSONString(s string) string {
	if len(s) < 2 || s[0] != '"' || s[len(s)-1] != '"' {
		return s
	}
	inner := s[1 : len(s)-1]
	// base64 文本不含反斜杠转义;若出现 \" 等仅做朴素还原。
	if !containsByte(inner, '\\') {
		return inner
	}
	out := make([]byte, 0, len(inner))
	for i := 0; i < len(inner); i++ {
		if inner[i] == '\\' && i+1 < len(inner) {
			i++
			switch inner[i] {
			case 'n':
				out = append(out, '\n')
			case 'r':
				out = append(out, '\r')
			case 't':
				out = append(out, '\t')
			default:
				out = append(out, inner[i])
			}
			continue
		}
		out = append(out, inner[i])
	}
	return string(out)
}

func containsByte(s string, b byte) bool {
	for i := 0; i < len(s); i++ {
		if s[i] == b {
			return true
		}
	}
	return false
}

// jsonQuote 把一个事件名转成 JSON 字符串字面量(最小转义),用于拼 socket.io EVENT 数组。
// 照搬 Rust json_quote:转义 " \ \n \r \t 与 <0x20 的控制字符(\uXXXX)。
func jsonQuote(s string) string {
	out := make([]byte, 0, len(s)+2)
	out = append(out, '"')
	for _, r := range s {
		switch r {
		case '"':
			out = append(out, '\\', '"')
		case '\\':
			out = append(out, '\\', '\\')
		case '\n':
			out = append(out, '\\', 'n')
		case '\r':
			out = append(out, '\\', 'r')
		case '\t':
			out = append(out, '\\', 't')
		default:
			if r < 0x20 {
				out = append(out, []byte(fmt.Sprintf("\\u%04x", r))...)
			} else {
				out = append(out, []byte(string(r))...)
			}
		}
	}
	out = append(out, '"')
	return string(out)
}
