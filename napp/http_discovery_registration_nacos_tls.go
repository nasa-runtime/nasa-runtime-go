package napp

import (
	"bytes"
	"crypto/x509"
	"encoding/pem"

	"nasa/nabase/httpclient"
)

// NewTransport 业务作用：按同一启动代的证书信任边界构造实际 Nacos 连接池。
// 参数说明：
// - config：宿主为该传输声明的总期限、容量和响应预算。
// - transport：该池的连接、握手及空闲预算。
// 返回：由宿主管理和关闭的独占池。包含 ca_pem 时仅信任该文件声明的根，并验证目标主机名。
func (file *NacosHTTPRegistrationFilePlan) NewTransport(config httpclient.Config, transport httpclient.TransportConfig) (*httpclient.Client, error) {
	if file == nil {
		return nil, ErrNacosHTTPRegistration
	}
	if roots := file.source.RootCAs; roots != nil {
		return httpclient.NewOwnedTLSClient(config, transport, roots, nil)
	}
	return httpclient.NewOwnedClient(config, transport)
}

// NewTransport 业务作用：给同代 gRPC 发布计划提供同一 Nacos 控制面的实际信任边界。
// 参数说明：
// - config：原 HTTP 总期限及容量。
// - transport：该池的连接、握手和空闲预算。
// 返回：由调用方管理和关闭的独占池。文件私有根存在时仅使用该集合进行 TLS 验证。
func (plan *NacosGRPCRegistrationFilePlan) NewTransport(config httpclient.Config, transport httpclient.TransportConfig) (*httpclient.Client, error) {
	if plan == nil || plan.file == nil {
		return nil, ErrNacosGRPCRegistration
	}
	return plan.file.NewTransport(config, transport)
}

// readNacosCA 业务作用：将原配置中的证书集合一次性解析为私有根，避免混用系统根或静默丢失文件信任材料。
// 参数说明：
// - raw：原 nacos.ca_pem 声明。
// 返回：非空的显式证书池。空、类型错误、非证书区块或畸形证书拒绝。
func readNacosCA(raw any) (*x509.CertPool, bool) {
	const begin = "-----BEGIN CERTIFICATE-----"
	const end = "-----END CERTIFICATE-----"
	text, valid := raw.(string)
	if !valid || len(text) > 1<<20 {
		return nil, false
	}
	material := bytes.TrimSpace([]byte(text))
	if len(material) == 0 {
		return nil, false
	}
	roots := x509.NewCertPool()
	for len(material) != 0 {
		if !bytes.HasPrefix(material, []byte(begin)) {
			return nil, false
		}
		endIndex := bytes.Index(material, []byte(end))
		if endIndex < len(begin) {
			return nil, false
		}
		endIndex += len(end)
		block, rest := pem.Decode(material[:endIndex])
		if block == nil || block.Type != "CERTIFICATE" || len(block.Headers) != 0 || len(rest) != 0 {
			return nil, false
		}
		certificate, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, false
		}
		roots.AddCert(certificate)
		material = bytes.TrimSpace(material[endIndex:])
	}
	return roots, true
}
