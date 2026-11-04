// 哈希(对照 Rust hash.rs / Java bcrypt/md5/sha*)。
//
// HEX 大小写:sha256 默认大写;md5(Java md5DigestAsHex=小写)/sha1/sha384/sha512 小写。
package ncrypto

import (
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"

	"golang.org/x/crypto/bcrypt"
)

// ==================== BCrypt ====================

// Bcrypt BCrypt 加密(密码哈希,随机盐,cost=10)。
//
// golang.org/x/crypto/bcrypt 默认产 `$2a$` 前缀 —— 恰好对齐 Java/jBCrypt 的 BCrypt.gensalt(),
// 且 Rust 侧也强制 `$2a$`(bcrypt crate 默认 `$2b$`,需手动改)。Go 标准已是 `$2a$`,无需特殊处理,
// 故 Rust 生成 of hash 能被 Java checkpw 验证,反之亦然。cost=10 对齐 Rust(bcrypt::hash_with_salt(.,10,.))。
func Bcrypt(content string) (string, error) {
	// bcrypt.GenerateFromPassword 内部用 crypto/rand 生成随机盐,默认输出 `$2a$` 版本。
	h, err := bcrypt.GenerateFromPassword(unsafeBytes(content), 10)
	if err != nil {
		return "", errEncrypt("bcrypt: %v", err)
	}
	return unsafeString(h), nil
}

// BcryptCheck 验证密码是否匹配 BCrypt 哈希(hash 自带 cost/盐,跨语言可互验)。出错即 false。
func BcryptCheck(content, hash string) bool {
	return bcrypt.CompareHashAndPassword(unsafeBytes(hash), unsafeBytes(content)) == nil
}

// ==================== MD5 / SHA ====================

// MD5 MD5 摘要(小写 hex,32 字符;对照 Java md5DigestAsHex)。仅遗留兼容。
func MD5(content string) string {
	sum := md5.Sum(unsafeBytes(content))
	return hexLower(sum[:])
}

// SHA256 SHA-256(大写 hex,默认;对照 Rust sha256(content) / Java sha256)。
func SHA256(content string) string {
	sum := sha256.Sum256(unsafeBytes(content))
	return hexUpper(sum[:])
}

// SHA256Cased SHA-256,upper=true 大写 / false 小写 hex。
func SHA256Cased(content string, upper bool) string {
	sum := sha256.Sum256(unsafeBytes(content))
	if upper {
		return hexUpper(sum[:])
	}
	return hexLower(sum[:])
}

// SHA1 SHA-1(小写 hex,40 字符)。已有碰撞,仅遗留兼容。
func SHA1(content string) string {
	sum := sha1.Sum(unsafeBytes(content))
	return hexLower(sum[:])
}

// SHA384 SHA-384(小写 hex,96 字符)。
func SHA384(content string) string {
	sum := sha512.Sum384(unsafeBytes(content))
	return hexLower(sum[:])
}

// SHA512 SHA-512(小写 hex,128 字符)。
func SHA512(content string) string {
	sum := sha512.Sum512(unsafeBytes(content))
	return hexLower(sum[:])
}
