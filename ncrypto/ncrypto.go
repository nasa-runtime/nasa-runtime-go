// Package ncrypto —— 密码学工具(L1),对照 Rust ncrypto / Java nasa-utils Encryptor 忠实移植。
//
// 本包是 L1 纯函数工具:hash / hmac / pbkdf2 / bcrypt / aes / rsa / ed25519 / base64 —— 无状态、纯函数,
// 直接 `import "nasa/ncrypto"` 调用。
//
// # 字节保真(跨语言互通硬约束)
//   - HEX 大小写按函数区分:`SHA256` 默认大写、AES-HEX 密文大写(对照 Java StringUtils.toHex);
//     md5/sha1/sha384/sha512/hmac*/pbkdf2/GenerateSalt/GenerateAESKeyHex 均小写。
//   - AES key = key 字符串的 UTF-8 字节(不解码),故 key 串长度必须 16/24/32(决定 AES-128/192/256)。
//   - AES-CBC 默认变体 IV = key 字节;AES-GCM 布局 = Base64(IV[12] ‖ ct ‖ tag[16])。
//   - RSA = PKCS1 v1.5;自动分段(encrypt 块=keyLen-11、decrypt 块=keyLen);私钥加密 = PKCS1 type-1。
//   - RSA/Ed25519 公钥 = Base64(X509 SPKI),私钥 = Base64(PKCS8)。
//
// # 安全改良(相对 Java 的免费升级,零互通代价)
//
// 所有随机值(salt / AES key / GCM IV / RSA_AES 临时 key)一律用 OS 安全 RNG(crypto/rand),
// 不复刻 Java StringUtils.random 的 Math.random()(非密码学 RNG)。这些值每次随机、永不上线固定,
// 不需要与 Java 逐字节一致。
//
// # 安全诚实标注(为互通保真照搬弱实践,新用途请避开)
//
// AES-ECB、AES-CBC 用 key 当 IV、RSA 私钥加密当机密性(实为签名语义)、MD5/SHA-1/HMAC-MD5 均为
// 遗留/弱实践,新(非互通)用途请改用 GCM/OAEP/Ed25519/SHA-256/PBKDF2/BCrypt。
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
