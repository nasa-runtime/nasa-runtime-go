// PBKDF2 密码派生(对照 Rust kdf.rs / Java PBKDF2WithHmacSHA256,小写 hex)。
package ncrypto

import (
	"crypto/pbkdf2"
	"crypto/sha256"
)

// PBKDF2 PBKDF2-HMAC-SHA256 派生密钥(小写 hex)。
// iterations 推荐 >= 100000;keyBits 如 128/256。salt 取其 UTF-8 字节(对照 Java)。
//
// iterations==0 / keyBits==0 fail-fast(对照 Java PBEKeySpec 抛 IllegalArgumentException):
// iterations=0 会退化成弱派生、keyBits=0 会返回空串(把配置错误伪装成合法输出),故返 error。
// keyBits 非 8 倍数沿用 /8 floor(JDK PBEKeySpec(...,129) 实测也返回 16 字节,不拒绝)。
//
// 跨语言 caveat:口令取 []byte(password)(UTF-8 编码)。ASCII 口令已与公认向量逐字节一致;
// 但 Java SunJCE 对非 ASCII 口令的内部编码可能与 UTF-8 不同,此时 Go 与 Java 派生结果会发散。
func PBKDF2(password, salt string, iterations, keyBits uint32) (string, error) {
	if iterations == 0 {
		return "", errConfig("PBKDF2 iterations 必须 > 0")
	}
	if keyBits == 0 {
		return "", errConfig("PBKDF2 key_bits 必须 > 0")
	}
	keyLen := int(keyBits / 8) // /8 floor,与 Rust 一致
	// Go 1.24+ 标准库 crypto/pbkdf2:pbkdf2.Key(hash, password, salt, iter, keyLen)。
	out, err := pbkdf2.Key(sha256.New, password, []byte(salt), int(iterations), keyLen)
	if err != nil {
		return "", errConfig("PBKDF2 派生失败: %v", err)
	}
	return hexLower(out), nil
}

// PBKDF2Default PBKDF2 默认(100000 次迭代,256 位密钥)。
func PBKDF2Default(password, salt string) (string, error) {
	return PBKDF2(password, salt, 100_000, 256)
}
