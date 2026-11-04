// HMAC 消息认证码(对照 Rust mac.rs / Java hmacMd5/Sha1/Sha256/Sha512 + *Base64 变体)。
//
// hex 输出小写;*Base64 输出标准 Base64。HMAC key 任意长度(直接取 secret 的 UTF-8 字节)。
//
// HMAC 用于校验时勿用 `==` 比串(时序侧信道)。请用 HMACSHA256Verify/HMACSHA512Verify 常量时间便捷函数
// (内部 hmac.Equal → crypto/subtle 常量时间比较),而非自行 HMACSHA256(..) == expected。
package ncrypto

import (
	"crypto/hmac"
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"hash"
)

// hmacHex 计算 HMAC 并输出小写 hex。HMAC 接受任意长度 key,不会失败。
func hmacHex(h func() hash.Hash, content, secret string) string {
	m := hmac.New(h, unsafeBytes(secret))
	m.Write(unsafeBytes(content))
	return hexLower(m.Sum(nil))
}

// hmacB64 计算 HMAC 并输出标准 Base64。
func hmacB64(h func() hash.Hash, content, secret string) string {
	m := hmac.New(h, unsafeBytes(secret))
	m.Write(unsafeBytes(content))
	return b64Encode(m.Sum(nil))
}

// HMACMD5 HMAC-MD5(小写 hex)。仅遗留兼容。
func HMACMD5(content, secret string) string { return hmacHex(md5.New, content, secret) }

// HMACSHA1 HMAC-SHA1(小写 hex,OAuth 1.0)。新系统建议 SHA256。
func HMACSHA1(content, secret string) string { return hmacHex(sha1.New, content, secret) }

// HMACSHA256 HMAC-SHA256(小写 hex)—— 最常用的 API 签名算法。
func HMACSHA256(content, secret string) string { return hmacHex(sha256.New, content, secret) }

// HMACSHA512 HMAC-SHA512(小写 hex)—— 如 Binance API v3 签名。
func HMACSHA512(content, secret string) string { return hmacHex(sha512.New, content, secret) }

// HMACSHA256Base64 HMAC-SHA256(Base64,部分 API 如 AWS 要求)。
func HMACSHA256Base64(content, secret string) string { return hmacB64(sha256.New, content, secret) }

// HMACSHA512Base64 HMAC-SHA512(Base64)。
func HMACSHA512Base64(content, secret string) string { return hmacB64(sha512.New, content, secret) }

// hmacVerify 以常量时间校验消息+密钥是否产出给定的小写 hex MAC。
// 内部用 hmac.Equal(底层 subtle.ConstantTimeCompare,不泄露首个不等字节位置),
// 从根上替代调用方可能误写的 HMACSHA256(..) == expected 时序敏感比较。
// expectedHex 非法 hex / 长度不符 → false(hex 合法性非机密,不影响 MAC 比较的常量时间性)。
func hmacVerify(h func() hash.Hash, content, secret, expectedHex string) bool {
	expected, err := hex.DecodeString(expectedHex)
	if err != nil {
		return false
	}
	m := hmac.New(h, unsafeBytes(secret))
	m.Write(unsafeBytes(content))
	return hmac.Equal(m.Sum(nil), expected)
}

// HMACSHA256Verify 常量时间校验 HMAC-SHA256(对照 HMACSHA256,expectedHex 为小写 hex)。
func HMACSHA256Verify(content, secret, expectedHex string) bool {
	return hmacVerify(sha256.New, content, secret, expectedHex)
}

// HMACSHA512Verify 常量时间校验 HMAC-SHA512(对照 HMACSHA512,expectedHex 为小写 hex)。
func HMACSHA512Verify(content, secret, expectedHex string) bool {
	return hmacVerify(sha512.New, content, secret, expectedHex)
}
