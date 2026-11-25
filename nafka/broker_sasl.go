package nafka

import (
	"strings"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// KafkaSASLMechanism 描述该 Kafka 来源使用的 broker SASL 交换机制。
type KafkaSASLMechanism string

const (
	KafkaSASLPlain       KafkaSASLMechanism = "PLAIN"
	KafkaSASLSCRAMSHA256 KafkaSASLMechanism = "SCRAM-SHA-256"
	KafkaSASLSCRAMSHA512 KafkaSASLMechanism = "SCRAM-SHA-512"
)

// KafkaSASLOptions 指定原生认证机制、凭据和明文连接的显式授权。
type KafkaSASLOptions struct {
	Mechanism      KafkaSASLMechanism
	Username       string
	Password       string
	AllowPlaintext bool
}

// KafkaSASL 是来源内每个原生 Kafka 角色复用的固定身份。
type KafkaSASL struct {
	mechanism      sasl.Mechanism
	allowPlaintext bool
}

// NewKafkaSASL 业务作用：冻结明确的 SASL 交换机制和原始凭据，避免协议错误转入其它认证方式。
// 参数说明：
// - options：有界用户名、密码和是否允许在无 TLS 的来源上使用该认证。
// 返回：不可变的认证配置。非法凭据或未知机制返回脱敏配置错误；创建来源时再核对传输模式。
func NewKafkaSASL(options KafkaSASLOptions) (*KafkaSASL, error) {
	if !validKafkaSASLText(options.Username, 1024) || !validKafkaSASLText(options.Password, 4096) {
		return nil, ErrConfig
	}
	var mechanism sasl.Mechanism
	auth := scram.Auth{
		User: options.Username,
		Pass: options.Password,
	}
	switch options.Mechanism {
	case KafkaSASLPlain:
		mechanism = plain.Auth{
			User: options.Username,
			Pass: options.Password,
		}.AsMechanism()
	case KafkaSASLSCRAMSHA256:
		mechanism = auth.AsSha256Mechanism()
	case KafkaSASLSCRAMSHA512:
		mechanism = auth.AsSha512Mechanism()
	default:
		return nil, ErrConfig
	}
	return &KafkaSASL{
		mechanism:      mechanism,
		allowPlaintext: options.AllowPlaintext,
	}, nil
}

// validKafkaSASLText 业务作用：验证可原样用于原生 SASL 通道的文本并拒绝字段分隔符。
// 参数说明：
// - value：未经裁剪的原始用户名或密码。
// - limit：该字段接受的 UTF-8 字节上限。
// 返回：有效且非空的文本为真，不重写凭据。
func validKafkaSASLText(value string, limit int) bool {
	return len(value) > 0 && len(value) <= limit && utf8.ValidString(value) && !strings.ContainsRune(value, '\x00')
}

// String 业务作用：避免默认诊断输出 Kafka SASL 凭据。
// 参数说明: 无。
// 返回：固定脱敏摘要。
func (o KafkaSASLOptions) String() string {
	return "KafkaSASLOptions(<redacted>)"
}

// GoString 业务作用：使详细配置诊断遵守同一凭据边界。
// 参数说明: 无。
// 返回：固定脱敏摘要。
func (o KafkaSASLOptions) GoString() string {
	return o.String()
}

// String 业务作用：隐藏原生机制内部保存的来源身份和凭据。
// 参数说明: 无。
// 返回：固定脱敏摘要。
func (s KafkaSASL) String() string {
	return "KafkaSASL(<redacted>)"
}

// GoString 业务作用：保持详细格式化也无法遍历实际凭据。
// 参数说明: 无。
// 返回：固定脱敏摘要。
func (s KafkaSASL) GoString() string {
	return s.String()
}
