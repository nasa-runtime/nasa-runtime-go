package napp

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"

	"nasa/nafka"
)

var ErrKafkaSourceSecurityMaterial = errors.New("napp: Kafka security material is unavailable or invalid")

const maxKafkaSourcePEM = 1 << 20

type kafkaSourceSecurity struct {
	tls         bool
	sasl        nafka.KafkaSASLOptions
	ca          string
	cert        string
	key         string
	keyPassword string
}

// decodeKafkaSourceSecurity 业务作用：核对实际 Kafka 传输模式、SASL 凭据和证书材料是否能够共同装配。
// 参数说明：
// - value：候选来源的 security 原节点。
// 返回：冻结的认证声明。混用协议、遗漏身份配对或未知选项在读取材料前拒绝。
func decodeKafkaSourceSecurity(value any) (kafkaSourceSecurity, error) {
	fields, valid := value.(map[string]any)
	if !valid {
		return kafkaSourceSecurity{}, ErrKafkaSourcePlanInvalid
	}
	var declaration kafkaSourceSecurity
	var credentials nafka.KafkaSASLOptions
	protocol := "PLAINTEXT"
	for field, value := range fields {
		text, valid := value.(string)
		if !valid || len(text) == 0 || len(text) > 4096 || strings.ContainsRune(text, '\x00') {
			return kafkaSourceSecurity{}, ErrKafkaSourcePlanInvalid
		}
		switch field {
		case "protocol":
			protocol = text
		case "sasl_mechanism":
			credentials.Mechanism = nafka.KafkaSASLMechanism(text)
		case "sasl_username":
			credentials.Username = text
		case "sasl_password":
			credentials.Password = text
		case "sasl_kerberos_realm":
			credentials.Kerberos.Realm = text
		case "sasl_kerberos_service_name":
			credentials.Kerberos.Service = text
		case "sasl_kerberos_config":
			credentials.Kerberos.ConfigFile = text
		case "sasl_kerberos_keytab":
			credentials.Kerberos.KeytabFile = text
		case "ssl_ca_location":
			declaration.ca = text
		case "ssl_certificate_location":
			declaration.cert = text
		case "ssl_key_location":
			declaration.key = text
		case "ssl_key_password":
			declaration.keyPassword = text
		default:
			return kafkaSourceSecurity{}, ErrKafkaSourcePlanInvalid
		}
	}
	var needsSASL bool
	switch protocol {
	case "PLAINTEXT":
	case "SSL":
		declaration.tls = true
	case "SASL_SSL":
		declaration.tls = true
		needsSASL = true
	case "SASL_PLAINTEXT":
		needsSASL = true
		credentials.AllowPlaintext = true
	default:
		return kafkaSourceSecurity{}, ErrKafkaSourcePlanInvalid
	}
	if !declaration.tls && (declaration.ca != "" || declaration.cert != "" || declaration.key != "") ||
		(declaration.cert == "") != (declaration.key == "") || declaration.keyPassword != "" && declaration.key == "" {
		// 证书和私钥形成完整身份，TLS 材料与明文声明冲突时不能忽略材料继续装配。
		return kafkaSourceSecurity{}, ErrKafkaSourcePlanInvalid
	}
	if !needsSASL && credentials != (nafka.KafkaSASLOptions{}) {
		return kafkaSourceSecurity{}, ErrKafkaSourcePlanInvalid
	}
	if needsSASL {
		if err := credentials.Validate(); err != nil {
			return kafkaSourceSecurity{}, ErrKafkaSourcePlanInvalid
		}
		declaration.sasl = credentials
	}
	return declaration, nil
}

// apply 业务作用：把已验证的安全声明冻结为当前 Kafka 来源的实际握手材料。
// 参数说明：
// - ctx：读入和校验材料的共同期限。
// - producer：接收来源统一传输和认证能力的冻结配置。
// 返回：全部材料通过后写入，失败后不交付部分权限，临时原始字节在退出时清除。
func (s kafkaSourceSecurity) apply(ctx context.Context, producer *nafka.ProducerConfig) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.tls {
		ca, err := readKafkaSourcePEM(ctx, s.ca)
		if err != nil {
			return err
		}
		defer clear(ca)
		cert, err := readKafkaSourcePEM(ctx, s.cert)
		if err != nil {
			return err
		}
		defer clear(cert)
		key, err := readKafkaSourcePEM(ctx, s.key)
		if err != nil {
			return err
		}
		defer clear(key)
		var identity []byte
		if len(cert) != 0 {
			identity = make([]byte, 0, len(cert)+len(key)+1)
			identity = append(identity, cert...)
			identity = append(identity, '\n')
			identity = append(identity, key...)
			defer clear(identity)
		}
		var password []byte
		if s.keyPassword != "" {
			password = []byte(s.keyPassword)
			defer clear(password)
		}
		frozen, err := nafka.NewKafkaTLS(nafka.KafkaTLSMaterial{
			CAPEM:       ca,
			IdentityPEM: identity,
			KeyPassword: password,
		})
		if err != nil {
			return ErrKafkaSourceSecurityMaterial
		}
		producer.TLS = frozen
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.sasl.Mechanism != "" {
		identity, err := nafka.NewKafkaSASLContext(ctx, s.sasl)
		if err != nil {
			if cause := ctx.Err(); cause != nil {
				return cause
			}
			return ErrKafkaSourceSecurityMaterial
		}
		producer.SASL = identity
	}
	return nil
}

// readKafkaSourcePEM 业务作用：仅从本轮显式声明的常规文件读取有限材料，失败诊断隔离本地路径和内容。
// 参数说明：
// - ctx：本次材料准备的期限。
// - path：配置中的 CA、证书或私钥路径，未指定时为空。
// 返回：独立文件字节，缺失、错类型或超限返回固定错误，检测到取消时销毁未交付字节。
func readKafkaSourcePEM(ctx context.Context, path string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if path == "" {
		return nil, nil
	}
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() < 1 || info.Size() > maxKafkaSourcePEM {
		return nil, ErrKafkaSourceSecurityMaterial
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, ErrKafkaSourceSecurityMaterial
	}
	defer file.Close()
	actual, err := file.Stat()
	if err != nil || !actual.Mode().IsRegular() || !os.SameFile(info, actual) {
		// 打开前后的资源必须一致，避免用语义不同的替换文件构造信任或身份。
		return nil, ErrKafkaSourceSecurityMaterial
	}
	data, err := io.ReadAll(io.LimitReader(file, maxKafkaSourcePEM+1))
	if err != nil || len(data) < 1 || len(data) > maxKafkaSourcePEM {
		clear(data)
		return nil, ErrKafkaSourceSecurityMaterial
	}
	if err := ctx.Err(); err != nil {
		clear(data)
		return nil, err
	}
	return data, nil
}
