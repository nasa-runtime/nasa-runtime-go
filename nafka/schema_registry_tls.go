package nafka

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"

	"nasa/nabase/httpclient"
)

const maxRegistryTLSMaterial = 1 << 20

// SchemaRegistryTLS 指定单个 HTTPS Registry 的私有 CA 和可选客户端证书链。
type SchemaRegistryTLS struct {
	CAPEM       []byte
	IdentityPEM []byte // 包含证书链和一个未加密 PKCS#8 私钥。
}

// String 业务作用：禁止默认格式化输出证书和客户端私钥。
// 参数说明: 无。
// 返回：不展开材料的固定诊断。
func (t SchemaRegistryTLS) String() string {
	return "SchemaRegistryTLS(<redacted>)"
}

// GoString 业务作用：详细配置诊断继续隔离证书和私钥内容。
// 参数说明: 无。
// 返回：同普通格式化的脱敏描述。
func (t SchemaRegistryTLS) GoString() string {
	return t.String()
}

// newSchemaRegistryTransport 业务作用：为固定 Registry 冻结信任域及客户端身份，同时保留主机名校验。
// 参数说明：
// - config：独立 HTTP 池的调用与读取额度。
// - material：可选私有 CA 和完整客户端身份。
// 返回：尚未拨号的独立客户端。证书或身份材料无法复验时拒绝建立传输。
func newSchemaRegistryTransport(config httpclient.Config, material *SchemaRegistryTLS) (*httpclient.Client, error) {
	transport := httpclient.DefaultTransportConfig()
	if material == nil || material.CAPEM == nil && material.IdentityPEM == nil {
		return httpclient.NewOwnedClient(config, transport)
	}
	var roots *x509.CertPool
	if material.CAPEM == nil {
		pool, err := x509.SystemCertPool()
		if err != nil {
			return nil, ErrSchemaRegistryConfig
		}
		roots = pool
	} else {
		certificates, err := registryTLSCertificates(material.CAPEM, false)
		if err != nil {
			return nil, err
		}
		// 明确提供 CA 时只信任此部署的根，防止独立认证域通过系统 CA 被意外扩大。
		roots = x509.NewCertPool()
		for _, certificate := range certificates {
			roots.AddCert(certificate)
		}
	}
	var identity *tls.Certificate
	if material.IdentityPEM != nil {
		if _, err := registryTLSCertificates(material.IdentityPEM, true); err != nil {
			return nil, err
		}
		certificate, err := tls.X509KeyPair(material.IdentityPEM, material.IdentityPEM)
		if err != nil {
			return nil, ErrSchemaRegistryConfig
		}
		identity = &certificate
	}
	return httpclient.NewOwnedTLSClient(config, transport, roots, identity)
}

// registryTLSCertificates 业务作用：在建立信任或客户端身份前逐个校验证书与私钥块，避免歧义材料。
// 参数说明：
// - material：最多一 MiB 的 PEM 证书集合或身份材料。
// - identity：客户端身份要求正好一个未加密 PKCS#8 私钥，信任集合仅接受证书。
// 返回：一到十六个可解析证书，额外块、错误私钥类型和截断输入均拒绝。
func registryTLSCertificates(material []byte, identity bool) ([]*x509.Certificate, error) {
	if len(material) == 0 || len(material) > maxRegistryTLSMaterial {
		return nil, ErrSchemaRegistryConfig
	}
	var certificates []*x509.Certificate
	hasKey := false
	for pending := bytes.TrimSpace(material); len(pending) != 0; {
		block, remainder := pem.Decode(pending)
		if block == nil || len(block.Headers) != 0 || !bytes.HasPrefix(pending, []byte("-----BEGIN "+block.Type+"-----")) {
			return nil, ErrSchemaRegistryConfig
		}
		consumed := pending[:len(pending)-len(remainder)]
		if bytes.Count(consumed, []byte("-----BEGIN ")) != 1 || bytes.Count(consumed, []byte("-----END ")) != 1 {
			return nil, ErrSchemaRegistryConfig
		}
		switch block.Type {
		case "CERTIFICATE":
			if len(certificates) >= 16 {
				return nil, ErrSchemaRegistryConfig
			}
			certificate, err := x509.ParseCertificate(block.Bytes)
			if err != nil {
				return nil, ErrSchemaRegistryConfig
			}
			certificates = append(certificates, certificate)
		case "PRIVATE KEY":
			if !identity || hasKey {
				return nil, ErrSchemaRegistryConfig
			}
			if _, err := x509.ParsePKCS8PrivateKey(block.Bytes); err != nil {
				return nil, ErrSchemaRegistryConfig
			}
			hasKey = true
		default:
			return nil, ErrSchemaRegistryConfig
		}
		pending = bytes.TrimSpace(remainder)
	}
	if len(certificates) == 0 || hasKey != identity {
		return nil, ErrSchemaRegistryConfig
	}
	return certificates, nil
}
