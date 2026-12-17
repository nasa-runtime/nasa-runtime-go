package ncrypto

import (
	"bytes"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"math/big"
)

// RSAPublicComponents 业务作用：导出供公钥交换使用的 RSA 分量，强度策略由发布者单独检查。
// 参数说明：
// - publicKeyB64：标准 Base64 编码的 SPKI DER。
// 返回：成功时返回无前导零的大端模数和指数，编码或 RSA 结构无效时返回配置错误。
func RSAPublicComponents(publicKeyB64 string) (modulusBE, exponentBE []byte, err error) {
	// 标准解码器允许换行和非规范填充，公钥交换要求唯一的编码形式。
	der, err := base64.StdEncoding.Strict().DecodeString(publicKeyB64)
	if err != nil || base64.StdEncoding.EncodedLen(len(der)) != len(publicKeyB64) {
		return nil, nil, errConfig("RSA 公钥需要规范的标准 Base64")
	}
	parsed, err := x509.ParsePKIXPublicKey(der)
	if err != nil {
		return nil, nil, errConfig("RSA 公钥 SPKI 无效")
	}
	key, ok := parsed.(*rsa.PublicKey)
	if !ok {
		return nil, nil, errConfig("SPKI 需要 RSA 公钥")
	}
	n, e := key.N.Bytes(), big.NewInt(int64(key.E)).Bytes()
	if rs256Key(n, e) == nil {
		return nil, nil, errConfig("RSA 公钥分量非法")
	}
	return n, e, nil
}

// rs256Key 业务作用：限制 RSA 公钥的结构和运算规模，避免对超长分量进行大整数运算。
// 参数说明：
// - modulusBE：无符号大端模数。
// - exponentBE：无符号大端指数。
// 返回：结构在支持范围内时返回独立的公钥，否则返回 nil。
func rs256Key(modulusBE, exponentBE []byte) *rsa.PublicKey {
	n := bytes.TrimLeft(modulusBE, "\x00")
	e := bytes.TrimLeft(exponentBE, "\x00")
	if len(n) == 0 || len(n) > 512 || n[len(n)-1]&1 == 0 || len(e) == 0 || len(e) > 5 {
		return nil
	}
	modulus := new(big.Int).SetBytes(n)
	exponent := new(big.Int).SetBytes(e)
	// 指数必须可无损转为本机 int，截断会改变验签使用的公钥。
	if exponent.BitLen() > 33 || exponent.Bit(0) == 0 || exponent.Uint64() < 3 ||
		exponent.Cmp(modulus) >= 0 || exponent.Uint64() > uint64(^uint(0)>>1) {
		return nil
	}
	return &rsa.PublicKey{
		N: modulus,
		E: int(exponent.Uint64()),
	}
}

// ValidateRS256PublicComponents 业务作用：发布公钥前检查结构与模数强度。
// 参数说明：
// - modulusBE：无符号大端模数。
// - exponentBE：无符号大端指数。
// 返回：分量结构有效且模数至少 2048 位时为真，不证明密钥归属。
func ValidateRS256PublicComponents(modulusBE, exponentBE []byte) bool {
	key := rs256Key(modulusBE, exponentBE)
	return key != nil && key.N.BitLen() >= 2048
}

// VerifyRS256Components 业务作用：验证原始消息字节的 SHA-256 与 RSA PKCS#1 v1.5 签名。
// 参数说明：
// - message：协议实际签署的字节序列。
// - signature：已解码的完整签名。
// - modulusBE：无符号大端模数。
// - exponentBE：无符号大端指数。
// 返回：仅验签成功时为真，强度准入和业务声明由调用方独立核验。
func VerifyRS256Components(message, signature, modulusBE, exponentBE []byte) bool {
	key := rs256Key(modulusBE, exponentBE)
	if key == nil || len(signature) != key.Size() {
		return false
	}
	digest := sha256.Sum256(message)
	return rsa.VerifyPKCS1v15(key, crypto.SHA256, digest[:], signature) == nil
}
