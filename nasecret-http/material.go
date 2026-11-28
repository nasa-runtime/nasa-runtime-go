package nasecret_http

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"

	"nasa/nasecret"
)

// prepareTLSHTTPIdentity 业务作用：从同代来源配对明确证书链和独立私钥，避免把其它材料填入客户端身份。
// 参数说明：
// - ctx：同一候选的准备期限。
// - snapshot：原材料的固定代次。
// - reference：可选身份配置，含证书链和私钥的各自引用。
// 返回：已经配对的独立身份、系统默认空身份或固定准备错误。
func prepareTLSHTTPIdentity(ctx context.Context, snapshot *nasecret.SecretSnapshot, reference *TLSIdentityRef) (*tls.Certificate, error) {
	if reference == nil {
		return nil, nil
	}
	certificates, err := copyTLSHTTPMaterial(ctx, snapshot, reference.CertificateChain)
	if err != nil {
		return nil, err
	}
	defer clear(certificates)
	privateKey, err := copyTLSHTTPMaterial(ctx, snapshot, reference.PrivateKey)
	if err != nil {
		return nil, err
	}
	defer clear(privateKey)
	if _, err := parseTLSHTTPCertificates(ctx, certificates); err != nil {
		if cancelled := ctx.Err(); cancelled != nil {
			return nil, cancelled
		}
		return nil, ErrTLSHTTPIdentity
	}
	if !validTLSHTTPPrivateKey(privateKey) {
		// 一个明确标签和唯一私钥才能进入配对，混合或意外解析后的类型不取得客户端身份。
		return nil, ErrTLSHTTPIdentity
	}
	identity, err := tls.X509KeyPair(certificates, privateKey)
	if err != nil {
		return nil, ErrTLSHTTPIdentity
	}
	return &identity, nil
}

// prepareTLSHTTPTrust 业务作用：将显式 PEM 集合转换到独立根集合，限制这个代次实际能信任的服务。
// 参数说明：
// - ctx：原候选的共同期限。
// - snapshot：实际拥有信任材料的原代次。
// - reference：完整私有根包的可选引用。
// 返回：独立集合；未声明使用系统根，声明材料为空、错误或混合块时拒绝。
func prepareTLSHTTPTrust(ctx context.Context, snapshot *nasecret.SecretSnapshot, reference string) (*x509.CertPool, error) {
	if reference == "" {
		return nil, nil
	}
	data, err := copyTLSHTTPMaterial(ctx, snapshot, reference)
	if err != nil {
		return nil, err
	}
	defer clear(data)
	certificates, err := parseTLSHTTPCertificates(ctx, data)
	if err != nil {
		return nil, err
	}
	// 明确配置的 CA 是本代全部信任集合，不能因私有根不足而扩大到系统集合。
	pool := x509.NewCertPool()
	for _, certificate := range certificates {
		pool.AddCert(certificate)
	}
	return pool, nil
}

// copyTLSHTTPMaterial 业务作用：借用同代秘密的独立有界副本，拒绝使用缺失或已经销毁的材料。
// 参数说明：
// - ctx：实际复制的总预算。
// - snapshot：该次准备捕获的原代次。
// - id：已经验证的材料身份。
// 返回：由调用者清除的独立字节；失败不交付材料或身份详情。
func copyTLSHTTPMaterial(ctx context.Context, snapshot *nasecret.SecretSnapshot, id string) ([]byte, error) {
	material, exists, err := snapshot.Copy(ctx, id)
	if cause := ctx.Err(); cause != nil {
		clear(material)
		return nil, cause
	}
	if err != nil || !exists || len(material) == 0 || len(material) > nasecret.MaxBytes {
		clear(material)
		return nil, ErrTLSHTTPMaterial
	}
	return material, nil
}

// parseTLSHTTPCertificates 业务作用：逐块验证一个完整证书链或根包，阻止无效内容以部分集合获得信任。
// 参数说明：
// - ctx：逐块解析使用的原期限。
// - material：候选持有的完整 PEM 字节。
// 返回：至少一个合法证书。错标签、缺失、剩余无效正文或取消拒绝整个集合。
func parseTLSHTTPCertificates(ctx context.Context, material []byte) ([]*x509.Certificate, error) {
	var certificates []*x509.Certificate
	for remaining := bytes.TrimSpace(material); len(remaining) > 0; {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		block, rest := decodeTLSHTTPPEM(remaining)
		if block == nil || block.Type != "CERTIFICATE" {
			return nil, ErrTLSHTTPTrust
		}
		certificate, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, ErrTLSHTTPTrust
		}
		certificates = append(certificates, certificate)
		remaining = bytes.TrimSpace(rest)
	}
	if len(certificates) == 0 {
		return nil, ErrTLSHTTPTrust
	}
	return certificates, nil
}

// validTLSHTTPPrivateKey 业务作用：确认唯一私钥标签匹配实际未加密 DER，再交给 TLS 配对。
// 参数说明：
// - material：作为单一私钥授权的 PEM 副本。
// 返回：未加密 PKCS#8 或 RSA PKCS#1 且无附加材料时为真。
func validTLSHTTPPrivateKey(material []byte) bool {
	block, rest := decodeTLSHTTPPEM(bytes.TrimSpace(material))
	if block == nil {
		return false
	}
	defer clear(block.Bytes)
	if len(bytes.TrimSpace(rest)) != 0 {
		return false
	}
	switch block.Type {
	case "PRIVATE KEY":
		_, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		return err == nil
	case "RSA PRIVATE KEY":
		_, err := x509.ParsePKCS1PrivateKey(block.Bytes)
		return err == nil
	default:
		return false
	}
}

// decodeTLSHTTPPEM 业务作用：从边界处解析下一块，禁止宽松查找后续块掩盖损坏或夹带的原材料。
// 参数说明：
// - material：已去除边界空白的剩余原 PEM。
// 返回：下一块和未读取正文；错标记、跳过损坏块、加密头或附加字段时返回空值。
func decodeTLSHTTPPEM(material []byte) (*pem.Block, []byte) {
	start := []byte("-----BEGIN ")
	if !bytes.HasPrefix(material, start) {
		return nil, nil
	}
	block, rest := pem.Decode(material)
	if block == nil {
		return nil, nil
	}
	if len(block.Headers) != 0 || bytes.Count(material[:len(material)-len(rest)], start) != 1 {
		clear(block.Bytes)
		return nil, nil
	}
	return block, rest
}
