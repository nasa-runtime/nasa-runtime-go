// 随机盐 / 密钥生成(对照 Rust rng.rs / Java generateSalt/generateAESKey/generateAESKeyHex/StringUtils.random)。
//
// 一律用 OS 安全 RNG(crypto/rand),不复刻 Java 的 Math.random()(非密码学)。这些值每次随机、
// 永不上线固定,不需与 Java 逐字节一致,故安全升级零互通代价。
package ncrypto

import (
	"crypto/rand"
	"math/big"
)

// GenerateSalt 生成随机盐(小写 hex)。byteLen 推荐 16 或 32。
func GenerateSalt(byteLen int) (string, error) {
	salt := make([]byte, byteLen)
	if _, err := rand.Read(salt); err != nil {
		return "", errEncrypt("生成盐失败: %v", err)
	}
	return hexLower(salt), nil
}

// GenerateAESKey 生成随机 AES 密钥(Base64 编码)。bits ∈ {128,192,256}。
//
// 非法 bits fail-fast(对照 Java KeyGenerator.init(bits) 抛 InvalidParameterException):
// bits=0 返回空串、bits=129 静默截断都会误导调用方,故返 error。
func GenerateAESKey(bits int) (string, error) {
	var l int
	switch bits {
	case 128:
		l = 16
	case 192:
		l = 24
	case 256:
		l = 32
	default:
		return "", errConfig("AES key bitLength 必须是 128/192/256")
	}
	key := make([]byte, l)
	if _, err := rand.Read(key); err != nil {
		return "", errEncrypt("生成 AES key 失败: %v", err)
	}
	return b64Encode(key), nil
}

// GenerateAESKeyHex 生成 16 字节随机 AES-128 密钥(小写 hex,32 字符,可直接作 EncryptAES 的 key 参数)。
func GenerateAESKeyHex() (string, error) {
	key := make([]byte, 16)
	if _, err := rand.Read(key); err != nil {
		return "", errEncrypt("生成 AES key 失败: %v", err)
	}
	return hexLower(key), nil
}

// randomAsciiCharset 对照 Rust random_ascii 的字符集([0-9a-zA-Z])。
const randomAsciiCharset = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"

// RandomASCII 生成 len 个 [0-9a-zA-Z] 随机字符(对照 Rust random_ascii / Java StringUtils.random,但用安全 RNG)。
// Web RSA_AES 策略的临时 AES key 用它(RandomASCII(16) = 16 字节 ASCII = 合法 AES-128 key)。
func RandomASCII(length int) (string, error) {
	out := make([]byte, length)
	n := big.NewInt(int64(len(randomAsciiCharset)))
	for i := 0; i < length; i++ {
		// crypto/rand 安全选取字符集索引(等价于 Rust gen_range(0..CHARS.len()))。
		idx, err := rand.Int(rand.Reader, n)
		if err != nil {
			return "", errEncrypt("生成随机 ASCII 失败: %v", err)
		}
		out[i] = randomAsciiCharset[idx.Int64()]
	}
	return string(out), nil
}
