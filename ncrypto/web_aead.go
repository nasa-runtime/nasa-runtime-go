package ncrypto

import (
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"strings"
	"unicode/utf8"
)

const (
	// WebAEADMasterKeyLen 是主密钥和派生方向密钥的固定字节数。
	WebAEADMasterKeyLen = 32
	// WebAEADNonceLen 是 Web AEAD 随机数的固定字节数。
	WebAEADNonceLen = 12
	webAEADTagLen   = 16
	webAEADMaxPlain = (uint64(1)<<32 - 2) * 16
	webAEADSalt     = "nasa-web-crypto/v2"
	webAEADAlg      = "A256GCM"
)

// DeriveWebAEADKey 业务作用：按原 Web 协议以主密钥、方向和受信业务域派生独立的认证密钥。
// 参数说明：
// - master：宿主交付的 32 字节高熵主密钥。
// - direction：精确的 request 或 response。
// - tenantScope：非空的已认证租户或稳定服务域。
// - keyScope：非空的路由静态密钥域。
// - kid：非空的已选主密钥标识，当前可用性由宿主判定。
// 返回：成功返回 32 字节方向密钥；参数或派生失败时返回零值及 KindConfig。
func DeriveWebAEADKey(master []byte, direction, tenantScope, keyScope, kid string) ([WebAEADMasterKeyLen]byte, error) {
	var key [WebAEADMasterKeyLen]byte
	if len(master) != WebAEADMasterKeyLen {
		return key, errConfig("Web AEAD 主密钥必须是 32 字节")
	}
	if direction != "request" && direction != "response" {
		return key, errConfig("Web AEAD 方向必须是 request 或 response")
	}

	var info strings.Builder
	var length [4]byte
	// 每个字段都绑定独立的字节长度，避免方向、租户或路由域可通过拼接取得同一密钥。
	for _, field := range [...]string{direction, tenantScope, keyScope, kid, webAEADAlg} {
		if len(field) == 0 || uint64(len(field)) > math.MaxUint32 || !utf8.ValidString(field) {
			return key, errConfig("Web AEAD 派生字段必须为非空且长度可表示的 UTF-8")
		}
		binary.BigEndian.PutUint32(length[:], uint32(len(field)))
		info.Write(length[:])
		info.WriteString(field)
	}
	derived, err := hkdf.Key(sha256.New, master, []byte(webAEADSalt), info.String(), len(key))
	if err != nil {
		return key, errConfig("Web AEAD 密钥派生失败")
	}
	copy(key[:], derived)
	clearModernBytes(derived)
	return key, nil
}

// EncryptWebAEAD 业务作用：以固定的 AES-256-GCM 绑定可信协议 AAD 并封装原始字节。
// 参数说明：
// - key：32 字节方向密钥。
// - nonce：12 字节随机数，同一密钥下的唯一性由调用方保证。
// - plaintext：宿主已限制大小的原始明文，可为空。
// - aad：宿主构造的认证上下文，可为空。
// 返回：密文后附 16 字节标签；非法 nonce 或密钥返回 KindConfig，正文超限返回 KindEncrypt。
func EncryptWebAEAD(key, nonce, plaintext, aad []byte) ([]byte, error) {
	if len(nonce) != WebAEADNonceLen {
		return nil, errConfig("Web AEAD nonce 必须是 12 字节")
	}
	aead, err := modernAEAD(key)
	if err != nil {
		return nil, errConfig("Web AEAD 密钥必须是 32 字节")
	}
	// 在进入 GCM 之前限制计数器范围，宿主传入超限内容时仍返回可处理的错误。
	if uint64(len(plaintext)) > webAEADMaxPlain || len(plaintext) > math.MaxInt-webAEADTagLen {
		return nil, errEncrypt("Web AEAD 明文超过算法上限")
	}
	return aead.Seal(nil, nonce, plaintext, aad), nil
}

// DecryptWebAEAD 业务作用：仅在 nonce、方向密钥、认证上下文和标签一致时交付完整业务明文。
// 参数说明：
// - key：与加密方向相同的 32 字节密钥。
// - nonce：原加密使用的 12 字节随机数。
// - ciphertext：密文及其 16 字节认证标签。
// - aad：与加密逐字节相同的认证上下文。
// 返回：通过认证时交付完整明文；长度或认证异常返回 KindDecrypt，密钥异常返回 KindConfig。
func DecryptWebAEAD(key, nonce, ciphertext, aad []byte) ([]byte, error) {
	if len(nonce) != WebAEADNonceLen || len(ciphertext) < webAEADTagLen || uint64(len(ciphertext)) > webAEADMaxPlain+webAEADTagLen {
		return nil, errDecrypt("Web AEAD nonce 或密文长度非法")
	}
	aead, err := modernAEAD(key)
	if err != nil {
		return nil, errConfig("Web AEAD 密钥必须是 32 字节")
	}
	// 认证完成前不把任何明文存储提供给调用方，失败仅返回固定类别。
	plaintext, err := aead.Open(nil, nonce, ciphertext, aad)
	if err != nil {
		return nil, errDecrypt("Web AEAD 认证失败")
	}
	return plaintext, nil
}
