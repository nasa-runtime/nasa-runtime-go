// Ed25519 现代椭圆曲线签名(对照 Rust ed25519.rs / Java generateEd25519KeyPair/signEd25519/verifyEd25519)。
// 密钥 = Base64(PKCS8 私钥 / SPKI 公钥);签名 = Base64(64 字节)。
package ncrypto

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
)

// GenerateEd25519KeyPair 生成 Ed25519 密钥对,返回 (私钥 Base64(PKCS8), 公钥 Base64(SPKI))。
func GenerateEd25519KeyPair() (priv string, pub string, err error) {
	pubKey, privKey, e := ed25519.GenerateKey(rand.Reader)
	if e != nil {
		return "", "", errEncrypt("Ed25519 生成: %v", e)
	}
	privDER, e := x509.MarshalPKCS8PrivateKey(privKey)
	if e != nil {
		return "", "", errEncrypt("Ed25519 私钥编码: %v", e)
	}
	pubDER, e := x509.MarshalPKIXPublicKey(pubKey)
	if e != nil {
		return "", "", errEncrypt("Ed25519 公钥编码: %v", e)
	}
	return b64Encode(privDER), b64Encode(pubDER), nil
}

// SignEd25519 Ed25519 私钥签名(Base64 输出,64 字节)。对照 Java signEd25519。
func SignEd25519(content, privateKeyB64 string) (string, error) {
	der, err := b64Decode(privateKeyB64)
	if err != nil {
		return "", errConfig("Ed25519 私钥 base64: %v", err)
	}
	key, err := x509.ParsePKCS8PrivateKey(der)
	if err != nil {
		return "", errConfig("Ed25519 私钥 PKCS8 解析: %v", err)
	}
	priv, ok := key.(ed25519.PrivateKey)
	if !ok {
		return "", errConfig("Ed25519 私钥不是 Ed25519 类型")
	}
	sig := ed25519.Sign(priv, []byte(content))
	return b64Encode(sig), nil
}

// VerifyEd25519 Ed25519 公钥验签。出错即 false。对照 Java verifyEd25519。
func VerifyEd25519(content, signB64, publicKeyB64 string) bool {
	der, err := b64Decode(publicKeyB64)
	if err != nil {
		return false
	}
	pubAny, err := x509.ParsePKIXPublicKey(der)
	if err != nil {
		return false
	}
	pub, ok := pubAny.(ed25519.PublicKey)
	if !ok {
		return false
	}
	sig, err := b64Decode(signB64)
	if err != nil {
		return false
	}
	if len(sig) != ed25519.SignatureSize {
		return false
	}
	return ed25519.Verify(pub, []byte(content), sig)
}
