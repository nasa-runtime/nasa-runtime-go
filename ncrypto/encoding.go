// Base64 / Hex 编码(对照 Rust encoding.rs / Java Base64 / StringUtils.toHex)。
//
//   - 多数函数用标准 Base64(带填充);仅 base64_url_* 用 URL-safe 无填充。
//   - HEX 大小写:Java StringUtils.toHex 产大写;小写变体再 toLowerCase。两套 helper 都给。
package ncrypto

import (
	"encoding/base64"
	"encoding/hex"
)

// b64Encode 标准 Base64 编码(带填充)。对照 Rust b64_encode(base64::STANDARD)。
func b64Encode(b []byte) string {
	n := base64.StdEncoding.EncodedLen(len(b))
	buf := make([]byte, n)
	base64.StdEncoding.Encode(buf, b)
	return unsafeString(buf)
}

// b64Decode 标准 Base64 解码。
func b64Decode(s string) ([]byte, error) {
	out, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return nil, errDecrypt("base64 解码失败: %v", err)
	}
	return out, nil
}

const hextableUpper = "0123456789ABCDEF"

// hexUpper 大写 hex(对照 Java toHex)。
// 为什么大写:Java StringUtils.toHex 默认输出大写,sha256 与 AES-HEX 密文必须大写才能跨语言逐字节互通。
func hexUpper(b []byte) string {
	dst := make([]byte, len(b)*2)
	for i, v := range b {
		dst[i*2] = hextableUpper[v>>4]
		dst[i*2+1] = hextableUpper[v&0x0f]
	}
	return unsafeString(dst)
}

// hexLower 小写 hex(Java 小写变体 = toHex 后再 toLowerCase)。
func hexLower(b []byte) string {
	dst := make([]byte, hex.EncodedLen(len(b)))
	hex.Encode(dst, b)
	return unsafeString(dst)
}

// hexDecode hex 解码(大小写均接受;Go hex.DecodeString 接受大小写混合)。
func hexDecode(s string) ([]byte, error) {
	out, err := hex.DecodeString(s)
	if err != nil {
		return nil, errDecrypt("hex 解码失败: %v", err)
	}
	return out, nil
}

// ==================== Base64 URL-safe(无填充,对照 Rust base64_url_*) ====================

// Base64URLEncode Base64 URL-safe 编码(无填充),用于 JWT / URL 参数(`+`→`-`,`/`→`_`,无末尾 `=`)。
// 用 RawURLEncoding 实现 URL-safe + 去 padding。
func Base64URLEncode(b []byte) string {
	n := base64.RawURLEncoding.EncodedLen(len(b))
	buf := make([]byte, n)
	base64.RawURLEncoding.Encode(buf, b)
	return unsafeString(buf)
}

// Base64URLEncodeStr Base64 URL-safe 编码(字符串输入,UTF-8 字节)。
func Base64URLEncodeStr(content string) string {
	b := unsafeBytes(content)
	n := base64.RawURLEncoding.EncodedLen(len(b))
	buf := make([]byte, n)
	base64.RawURLEncoding.Encode(buf, b)
	return unsafeString(buf)
}

// Base64URLDecode Base64 URL-safe 解码(返回字节)。
func Base64URLDecode(encoded string) ([]byte, error) {
	out, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return nil, errDecrypt("base64url 解码失败: %v", err)
	}
	return out, nil
}

// Base64URLDecodeStr Base64 URL-safe 解码为 UTF-8 字符串。
func Base64URLDecodeStr(encoded string) (string, error) {
	b, err := Base64URLDecode(encoded)
	if err != nil {
		return "", err
	}
	return unsafeString(b), nil
}
