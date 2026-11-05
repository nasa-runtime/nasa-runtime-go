package cacheable

import (
	"bytes"
	"encoding/json"
	"errors"
	"unicode/utf8"
)

// MaxInvalidationBytes 限制单条广播 JSON 正文，不包含 Redis 驱动接收时的缓冲分配。
const MaxInvalidationBytes = 64 << 10

// MaxInvalidationIdentityBytes 限制 scene 与 key 的 UTF-8 原文字节总数。
const MaxInvalidationIdentityBytes = 32 << 10

var ErrInvalidationMessage = errors.New("cache invalidation message invalid or too large")

// InvalidationMessage 与共享广播协议使用相同的 JSON 字段；不做 trim、大小写转换或 Unicode 归一化。
type InvalidationMessage struct {
	Scene string `json:"scene"`
	Key   string `json:"key"`
}

// EncodeInvalidation 业务作用：把完整缓存身份编码为跨节点 JSON，避免分隔符造成误失效。
// 参数说明：
// - message：scene 与 key 原文，必须是有效 UTF-8，合计不超过 MaxInvalidationIdentityBytes。
// 返回：不超过 MaxInvalidationBytes 的 JSON 正文；非法身份或转义后超限返回稳定错误，不发送消息。
func EncodeInvalidation(message InvalidationMessage) ([]byte, error) {
	if !validInvalidationIdentity(message) {
		return nil, ErrInvalidationMessage
	}
	data, err := json.Marshal(message)
	if err != nil || len(data) > MaxInvalidationBytes {
		return nil, ErrInvalidationMessage
	}
	return data, nil
}

// DecodeInvalidation 业务作用：在失效操作前确认共享 JSON 的精确身份字段与 Unicode 合法性。
// 参数说明：
// - data：完整 Pub/Sub 正文，允许空白及未知字段，但 scene/key 必须恰好出现一次且为字符串。
// 返回：保留原始身份；非对象、缺失、null、重复身份字段、非法 Unicode 或超限均拒绝，不猜测旧分隔符格式。
func DecodeInvalidation(data []byte) (InvalidationMessage, error) {
	var message InvalidationMessage
	if len(data) == 0 || len(data) > MaxInvalidationBytes || !utf8.Valid(data) || !json.Valid(data) || !validInvalidationUnicode(data) {
		return message, ErrInvalidationMessage
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	start, err := decoder.Token()
	if err != nil || start != json.Delim('{') {
		return message, ErrInvalidationMessage
	}
	var seenScene, seenKey bool
	for decoder.More() {
		field, err := decoder.Token()
		if err != nil {
			return InvalidationMessage{}, ErrInvalidationMessage
		}
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err != nil {
			return InvalidationMessage{}, ErrInvalidationMessage
		}
		switch field {
		case "scene":
			if seenScene || len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &message.Scene) != nil {
				return InvalidationMessage{}, ErrInvalidationMessage
			}
			seenScene = true
		case "key":
			if seenKey || len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &message.Key) != nil {
				return InvalidationMessage{}, ErrInvalidationMessage
			}
			seenKey = true
		}
	}
	if !seenScene || !seenKey || !validInvalidationIdentity(message) {
		return InvalidationMessage{}, ErrInvalidationMessage
	}
	return message, nil
}

// validInvalidationIdentity 业务作用：按字节校验身份而不改变其业务含义。
// 参数说明：
// - message：已解码或准备编码的身份。
// 返回：有效 UTF-8 且合计有界时为 true，空字符串按协议保留为合法身份。
func validInvalidationIdentity(message InvalidationMessage) bool {
	return utf8.ValidString(message.Scene) && utf8.ValidString(message.Key) &&
		len(message.Scene) <= MaxInvalidationIdentityBytes && len(message.Key) <= MaxInvalidationIdentityBytes-len(message.Scene)
}

// validInvalidationUnicode 业务作用：拒绝 JSON 解码会替换的孤立 UTF-16 surrogate，防止失效身份漂移。
// 参数说明：
// - data：已经通过 JSON 结构和原文字节 UTF-8 校验的正文。
// 返回：所有字符串的 Unicode 转义成对且有效时为 true，不改变正常转义的编码形式。
func validInvalidationUnicode(data []byte) bool {
	quoted := false
	for i := 0; i < len(data); i++ {
		if data[i] == '"' {
			quoted = !quoted
			continue
		}
		if !quoted || data[i] != '\\' {
			continue
		}
		i++
		if data[i] != 'u' {
			continue
		}
		value := invalidationHex(data[i+1 : i+5])
		i += 4
		if value >= 0xdc00 && value <= 0xdfff {
			return false
		}
		if value >= 0xd800 && value <= 0xdbff {
			if i+6 >= len(data) || data[i+1] != '\\' || data[i+2] != 'u' {
				return false
			}
			low := invalidationHex(data[i+3 : i+7])
			if low < 0xdc00 || low > 0xdfff {
				return false
			}
			i += 6
		}
	}
	return true
}

// invalidationHex 业务作用：读取已经由 JSON 结构检查确认的四位十六进制转义。
// 参数说明：
// - digits：恰好四个合法十六进制 ASCII 字节。
// 返回：UTF-16 code unit；只用于 Unicode surrogate 配对检查。
func invalidationHex(digits []byte) uint16 {
	var value uint16
	for _, digit := range digits {
		value <<= 4
		switch {
		case digit >= '0' && digit <= '9':
			value |= uint16(digit - '0')
		case digit >= 'A' && digit <= 'F':
			value |= uint16(digit - 'A' + 10)
		default:
			value |= uint16(digit - 'a' + 10)
		}
	}
	return value
}
