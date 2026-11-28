package nafka

import (
	"crypto/tls"
	"crypto/x509"

	"nasa/nabase/httpclient"
)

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
		certificates, err := kafkaTLSCertificates(material.CAPEM, kafkaTLSRoots)
		if err != nil {
			return nil, ErrSchemaRegistryConfig
		}
		// 明确提供 CA 时只信任此部署的根，防止独立认证域通过系统 CA 被意外扩大。
		roots = x509.NewCertPool()
		for _, certificate := range certificates {
			roots.AddCert(certificate)
		}
	}
	var identity *tls.Certificate
	if material.IdentityPEM != nil {
		if _, err := kafkaTLSCertificates(material.IdentityPEM, kafkaTLSRegistryIdentity); err != nil {
			return nil, ErrSchemaRegistryConfig
		}
		certificate, err := tls.X509KeyPair(material.IdentityPEM, material.IdentityPEM)
		if err != nil {
			return nil, ErrSchemaRegistryConfig
		}
		identity = &certificate
	}
	return httpclient.NewOwnedTLSClient(config, transport, roots, identity)
}
