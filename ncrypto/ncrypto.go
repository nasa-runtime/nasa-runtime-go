// Package ncrypto 提供密码、签名、哈希、KDF、随机值及编码工具。
// AES key 直接使用字符串原始字节；随机密钥生成器的 Base64 输出需显式解码。
// EncryptAESGCM 的 Base64 密文依次包含 nonce、密文和认证标签。Web AEAD 入口单独接收 nonce 和业务 AAD。
// 兼容 ECB、CBC 和 RSA 私钥运算不提供通用的现代认证加密合同，密钥与身份边界由宿主管理。
// EncryptModern 写入Argon2id/AES-256-GCM的NC2，DecryptModern兼容只读NC1，可显式绑定AAD。
// ParseModernToken仅作有界结构与成本预检，不证明口令或明文有效；密钥轮换由宿主负责。
package ncrypto

import "fmt"

// CryptoErrorKind 区分错误类别(对照 Rust CryptoError 的三个变体 + Java EncryptException/DecryptException)。
type CryptoErrorKind int

const (
	// KindEncrypt 加密 / 编码失败。
	KindEncrypt CryptoErrorKind = iota
	// KindDecrypt 解密 / 解码 / 验签失败。
	KindDecrypt
	// KindConfig 配置 / 参数非法(如 RSA keysize < 2048、AES key 长度错)。
	KindConfig
)

// CryptoError 统一错误类型(对照 Rust 的 CryptoError 枚举)。
type CryptoError struct {
	Kind CryptoErrorKind
	Msg  string
}

// Error 业务作用：展示既有密码学错误的类别与保存的原因，调用方须避免传入秘密正文。
// 参数说明: 无。
// 返回：带类别前缀的原因文本，不主动脱敏或记录日志。
func (e *CryptoError) Error() string {
	switch e.Kind {
	case KindEncrypt:
		return "crypto encrypt error: " + e.Msg
	case KindDecrypt:
		return "crypto decrypt error: " + e.Msg
	case KindConfig:
		return "crypto config error: " + e.Msg
	default:
		return "crypto error: " + e.Msg
	}
}

// errEncrypt 业务作用：为既有加密或编码入口封装阶段错误。
// 参数说明：
// - format：不含秘密的原因模板。
// - a：用于模板的诊断参数，由调用方负责脱敏。
// 返回：保留格式化原因的加密错误，不执行日志IO。
func errEncrypt(format string, a ...any) *CryptoError {
	return &CryptoError{
		Kind: KindEncrypt,
		Msg:  fmt.Sprintf(format, a...),
	}
}

// errDecrypt 业务作用：为既有解码、认证或解密入口封装阶段错误。
// 参数说明：
// - format：不含秘密的原因模板。
// - a：用于模板的诊断参数，由调用方负责脱敏。
// 返回：保留格式化原因的解密错误，不改变密码学状态。
func errDecrypt(format string, a ...any) *CryptoError {
	return &CryptoError{
		Kind: KindDecrypt,
		Msg:  fmt.Sprintf(format, a...),
	}
}

// errConfig 业务作用：在既有密码学入口拒绝不满足算法约束的配置。
// 参数说明：
// - format：不含秘密的约束说明模板。
// - a：用于模板的诊断参数，由调用方负责脱敏。
// 返回：保留格式化原因的配置错误，不尝试算法降级。
func errConfig(format string, a ...any) *CryptoError {
	return &CryptoError{
		Kind: KindConfig,
		Msg:  fmt.Sprintf(format, a...),
	}
}

// AesMode 选择 AES 加密模式(对照 Rust AesMode / Java transformation 的 ECB/CBC 选择)。
type AesMode int

const (
	// AesEcbPkcs5 = AES/ECB/PKCS5Padding(默认;相同明文→相同密文,弱)。
	AesEcbPkcs5 AesMode = iota
	// AesCbcPkcs5 = AES/CBC/PKCS5Padding,IV = key 字节(默认变体;IV 不应等于 key,弱)。
	AesCbcPkcs5
)

// EncOutput 选择 AES 输出 / 输入编码(对照 Rust EncOutput / Java EncryptMode)。
type EncOutput int

const (
	// EncBase64 标准 Base64(带填充)。
	EncBase64 EncOutput = iota
	// EncHex 大写 HEX(对照 Java toHex 为大写)。
	EncHex
)
