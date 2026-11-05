// Package ncrypto 提供密码、签名、哈希、KDF、随机值及编码工具。
// AES key 直接使用字符串原始字节；随机密钥生成器的 Base64 输出需显式解码。
// AES-GCM 密文使用 nonce、密文和认证 tag 的 Base64 表示，当前入口不接收 AAD。
// 兼容 ECB、CBC 和 RSA 私钥运算不提供通用的现代认证加密合同，密钥与身份边界由宿主管理。
// 本包没有 NC1/NC2 令牌或统一秘密轮换入口；跨语言调用需固定实际编码和参数。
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

// 三个内部构造器,对应 Rust 的 CryptoError::encrypt/decrypt/config。
func errEncrypt(format string, a ...any) *CryptoError {
	return &CryptoError{Kind: KindEncrypt, Msg: fmt.Sprintf(format, a...)}
}
func errDecrypt(format string, a ...any) *CryptoError {
	return &CryptoError{Kind: KindDecrypt, Msg: fmt.Sprintf(format, a...)}
}
func errConfig(format string, a ...any) *CryptoError {
	return &CryptoError{Kind: KindConfig, Msg: fmt.Sprintf(format, a...)}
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
