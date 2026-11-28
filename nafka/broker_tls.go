package nafka

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"

	"github.com/twmb/franz-go/pkg/kgo"
)

const maxKafkaTLSMaterial = 1 << 20

// KafkaTLSMaterial 提供 broker 信任根和可选的 PEM 客户端身份。加密 PKCS#8 私钥需要 KeyPassword。
type KafkaTLSMaterial struct {
	CAPEM       []byte
	IdentityPEM []byte
	KeyPassword []byte
}

// KafkaTLS 是来源内全部原生连接复用的不可变 TLS 配置。
type KafkaTLS struct {
	config *tls.Config
}

type kafkaTLSMaterialUse uint8

const (
	kafkaTLSRoots kafkaTLSMaterialUse = iota
	kafkaTLSBrokerIdentity
	kafkaTLSRegistryIdentity
)

// NewKafkaTLS 业务作用：在连接前冻结 Kafka broker 的认证根和可选的 mTLS 身份。
// 参数说明：
// - material：可选私有 CA 和客户端 PEM 身份。CAPEM 为 nil 时采用系统根，KeyPassword 仅用于加密私钥。
// 返回：TLS 配置。私有根替换系统根，握手验证实际拨号主机；无效、歧义、超限或不匹配的材料返回 ErrConfig。
func NewKafkaTLS(material KafkaTLSMaterial) (*KafkaTLS, error) {
	config := &tls.Config{MinVersion: tls.VersionTLS12}
	if material.CAPEM != nil {
		certificates, err := kafkaTLSCertificates(material.CAPEM, kafkaTLSRoots)
		if err != nil {
			return nil, err
		}
		// 私有根构成此来源的确定信任域，不能因系统根认证了同名证书而放宽 broker 身份。
		config.RootCAs = x509.NewCertPool()
		for _, certificate := range certificates {
			config.RootCAs.AddCert(certificate)
		}
	}
	identityPEM := material.IdentityPEM
	if material.KeyPassword != nil {
		unlocked, err := unlockKafkaTLSIdentity(identityPEM, material.KeyPassword)
		if err != nil {
			return nil, err
		}
		defer clear(unlocked)
		identityPEM = unlocked
	}
	if identityPEM != nil {
		if _, err := kafkaTLSCertificates(identityPEM, kafkaTLSBrokerIdentity); err != nil {
			return nil, err
		}
		identity, err := tls.X509KeyPair(identityPEM, identityPEM)
		if err != nil {
			return nil, ErrConfig
		}
		config.Certificates = []tls.Certificate{identity}
	}
	return &KafkaTLS{config: config}, nil
}

// String 业务作用：避免默认 Kafka TLS 材料诊断暴露 PEM、私钥或密码。
// 参数说明: 无。
// 返回：固定写法，不读取材料。
func (m KafkaTLSMaterial) String() string {
	return "KafkaTLSMaterial(<redacted>)"
}

// GoString 业务作用：使详细配置诊断遵守同一材料脱敏边界。
// 参数说明: 无。
// 返回：固定摘要，不展开证书、私钥或密码。
func (m KafkaTLSMaterial) GoString() string {
	return m.String()
}

// String 业务作用：避免来源诊断遍历原生安全配置和证书身份。
// 参数说明: 无。
// 返回：固定摘要。
func (t KafkaTLS) String() string {
	return "KafkaTLS(<redacted>)"
}

// GoString 业务作用：令详细诊断维持原生安全配置的私密性。
// 参数说明: 无。
// 返回：固定摘要。
func (t KafkaTLS) GoString() string {
	return t.String()
}

// newKafkaClient 业务作用：将全部原生 Kafka 角色固定到同一来源网络与安全边界。
// 参数说明：
// - config：冻结的来源地址、TLS 与 SASL 配置。
// - options：角色特定的操作参数。
// 返回：原生客户端，TLS 来源对每个实际 broker 地址验证主机，不以 bootstrap 名称替代后续连接或回退到明文。
func newKafkaClient(config ProducerConfig, options ...kgo.Opt) (*kgo.Client, error) {
	options = append(options, kgo.SeedBrokers(config.Brokers...))
	if config.TLS != nil {
		// 统一设置传输在角色选项之后，生产 lane、消费、观测及回放均不能跳过来源认证。
		options = append(options, kgo.DialTLSConfig(config.TLS.config))
	}
	if config.SASL != nil {
		// 每个原生角色使用相同的固定机制，独立创建的管理或事务连接不能跳过认证。
		options = append(options, kgo.SASL(config.SASL.mechanism))
	}
	return kgo.NewClient(options...)
}

// kafkaTLSCertificates 业务作用：在建立 Kafka 或 Registry 信任与客户端身份前逐块核验证书材料。
// 参数说明：
// - material：最多一 MiB 的 PEM 证书集合或身份材料。
// - use：信任根只接收证书，Registry 身份要求一个未加密 PKCS#8 私钥，broker 身份还接受 RSA PKCS#1 和 EC SEC1。
// 返回：一到十六个可解析证书，额外块、错误私钥类型和截断输入均拒绝。
func kafkaTLSCertificates(material []byte, use kafkaTLSMaterialUse) ([]*x509.Certificate, error) {
	if len(material) == 0 || len(material) > maxKafkaTLSMaterial {
		return nil, ErrConfig
	}
	var certificates []*x509.Certificate
	hasKey := false
	for pending := bytes.TrimSpace(material); len(pending) != 0; {
		block, remainder := decodeKafkaTLSBlock(pending)
		if block == nil {
			return nil, ErrConfig
		}
		switch block.Type {
		case "CERTIFICATE":
			if len(certificates) >= 16 {
				return nil, ErrConfig
			}
			certificate, err := x509.ParseCertificate(block.Bytes)
			if err != nil {
				return nil, ErrConfig
			}
			certificates = append(certificates, certificate)
		case "PRIVATE KEY", "RSA PRIVATE KEY", "EC PRIVATE KEY":
			if hasKey || use == kafkaTLSRoots || use == kafkaTLSRegistryIdentity && block.Type != "PRIVATE KEY" {
				return nil, ErrConfig
			}
			// 按明确的 PEM 标签校验 DER，避免通用配对解析器将标错的块解释为另一种身份。
			var err error
			switch block.Type {
			case "PRIVATE KEY":
				_, err = x509.ParsePKCS8PrivateKey(block.Bytes)
			case "RSA PRIVATE KEY":
				_, err = x509.ParsePKCS1PrivateKey(block.Bytes)
			case "EC PRIVATE KEY":
				_, err = x509.ParseECPrivateKey(block.Bytes)
			}
			if err != nil {
				return nil, ErrConfig
			}
			hasKey = true
		default:
			return nil, ErrConfig
		}
		pending = bytes.TrimSpace(remainder)
	}
	if len(certificates) == 0 || hasKey != (use != kafkaTLSRoots) {
		return nil, ErrConfig
	}
	return certificates, nil
}

// decodeKafkaTLSBlock 业务作用：要求从当前位置严格读取一个 PEM 块，防止解析器跳过不透明或错位的凭据。
// 参数说明：
// - pending：从第一个非空白字节开始的剩余材料。
// 返回：格式完整的首块和剩余字节。块边界歧义、嵌套或带额外头时返回空块。
func decodeKafkaTLSBlock(pending []byte) (*pem.Block, []byte) {
	block, remainder := pem.Decode(pending)
	if block == nil || len(block.Headers) != 0 || !bytes.HasPrefix(pending, []byte("-----BEGIN "+block.Type+"-----")) {
		return nil, nil
	}
	consumed := pending[:len(pending)-len(remainder)]
	if bytes.Count(consumed, []byte("-----BEGIN ")) != 1 || bytes.Count(consumed, []byte("-----END ")) != 1 {
		return nil, nil
	}
	return block, remainder
}
