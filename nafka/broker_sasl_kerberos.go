package nafka

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"slices"
	"strings"
	"unicode"

	"github.com/oiweiwei/gokrb5.fork/v9/client"
	"github.com/oiweiwei/gokrb5.fork/v9/config"
	"github.com/oiweiwei/gokrb5.fork/v9/gssapi"
	"github.com/oiweiwei/gokrb5.fork/v9/iana/keyusage"
	"github.com/oiweiwei/gokrb5.fork/v9/iana/nametype"
	"github.com/oiweiwei/gokrb5.fork/v9/keytab"
	"github.com/oiweiwei/gokrb5.fork/v9/spnego"
	"github.com/oiweiwei/gokrb5.fork/v9/types"
	"github.com/twmb/franz-go/pkg/sasl"
)

// errKafkaSASLAuthentication 保护认证失败诊断中的 KDC 位置与服务身份。
var errKafkaSASLAuthentication = errors.New("Kafka SASL authentication failed")

const maxKafkaKerberosFile = 1 << 20

// KafkaKerberosOptions 固定客户端 realm、broker 服务名和两份本地引导文件的范围。
type KafkaKerberosOptions struct {
	Realm      string
	Service    string
	ConfigFile string
	// KeytabFile 与 KafkaSASLOptions.Password 恰好配置一个。
	KeytabFile string
}

type kafkaKerberosMechanism struct {
	username string
	realm    string
	service  string
	password string
	config   *config.Config
	keytab   *keytab.Keytab
}

type kafkaKerberosSession struct {
	key types.EncryptionKey
}

// validate 业务作用：在读入引导材料前确认 Kerberos 客户端与 broker 服务身份没有歧义。
// 参数说明：
// - username：不带 realm 后缀的 Kerberos 客户端 principal。
// - password：宿主配置的替代凭据，与本地 keytab 互斥。
// 返回：身份、文件位置和凭据方式完整时为 nil，否则返回固定配置错误。
func (o KafkaKerberosOptions) validate(username, password string) error {
	if !validKerberosName(username, 1024) || !validKerberosName(o.Realm, 255) || !validKerberosName(o.Service, 255) ||
		strings.ContainsAny(o.Service+o.Realm, "/:") || !validKafkaSASLText(o.ConfigFile, 4096) ||
		(o.KeytabFile == "") == (password == "") {
		return ErrConfig
	}
	if o.KeytabFile != "" && !validKafkaSASLText(o.KeytabFile, 4096) || password != "" && !validKafkaSASLText(password, 4096) {
		return ErrConfig
	}
	return nil
}

// validKerberosName 业务作用：保护 realm 与服务票据目标的分隔边界。
// 参数说明：
// - name：宿主给定的原样标识。
// - limit：该标识允许的字节上限。
// 返回：非空有效文本且没有 realm 分隔符、空白和控制字符时为 true。
func validKerberosName(name string, limit int) bool {
	return validKafkaSASLText(name, limit) && !strings.ContainsRune(name, '@') && strings.IndexFunc(name, func(r rune) bool {
		return unicode.IsControl(r) || unicode.IsSpace(r)
	}) < 0
}

// prepareKafkaKerberos 业务作用：把显式本地 Kerberos 配置与凭据冻结到来源，避免拨号时读取进程默认身份。
// 参数说明：
// - ctx：准备本地引导材料的取消与期限。
// - options：已校验的客户端身份、服务和引导文件。
// 返回：供 Kafka 来源的所有角色复用的不可变机制；文件或解析失败返回脱敏错误。
func prepareKafkaKerberos(ctx context.Context, options KafkaSASLOptions) (sasl.Mechanism, error) {
	material := options.Kerberos
	body, err := readKafkaKerberosFile(ctx, material.ConfigFile)
	if err != nil {
		return nil, err
	}
	defer clear(body)
	cfg, err := config.NewFromReader(bytes.NewReader(body))
	if err != nil {
		return nil, ErrConfig
	}
	mechanism := &kafkaKerberosMechanism{
		username: options.Username,
		realm:    material.Realm,
		service:  material.Service,
		password: options.Password,
		config:   cfg,
	}
	if material.KeytabFile != "" {
		body, err := readKafkaKerberosFile(ctx, material.KeytabFile)
		if err != nil {
			return nil, err
		}
		defer clear(body)
		table := keytab.New()
		if err := table.Unmarshal(body); err != nil {
			return nil, ErrConfig
		}
		// 固定 keytab 必须实际包含本身份的可用加密类型，避免交付只能反复失败的来源。
		principal := types.NewPrincipalName(nametype.KRB_NT_PRINCIPAL, options.Username)
		available := false
		for _, encryption := range cfg.LibDefaults.DefaultTktEnctypeIDs {
			if key, _, err := table.GetEncryptionKey(principal, material.Realm, 0, encryption); err == nil && len(key.KeyValue) != 0 {
				available = true
				break
			}
		}
		if !available {
			return nil, ErrConfig
		}
		mechanism.keytab = table
	}
	return mechanism, nil
}

// Name 业务作用：让 Kafka 只协商当前固定的 Kerberos SASL 机制。
// 参数说明: 无。
// 返回：Kafka 标准 GSSAPI 机制名。
func (*kafkaKerberosMechanism) Name() string {
	return string(KafkaSASLGSSAPI)
}

// Authenticate 业务作用：用独立 Kerberos 客户端取得连接目标的服务票据并开始 GSSAPI 交换。
// 参数说明：
// - ctx：原 Kafka 连接的生命周期。
// - address：实际拨号 broker 的地址，其主机名是票据服务身份的一部分。
// 返回：认证会话及首个交换帧；票据获取或交换准备失败时拒绝并丢弃本轮票据。
func (m *kafkaKerberosMechanism) Authenticate(ctx context.Context, address string) (sasl.Session, []byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	host, _, err := net.SplitHostPort(address)
	if err != nil || host == "" {
		return nil, nil, errKafkaSASLAuthentication
	}
	// 客户端可能调整同 realm 的 KDC 顺序，只允许本轮使用独立副本，避免并行握手改写冻结配置。
	conf := *m.config
	conf.Realms = slices.Clone(conf.Realms)
	for i := range conf.Realms {
		conf.Realms[i].KDC = slices.Clone(conf.Realms[i].KDC)
	}
	transport := client.Dialer(kafkaKDCDialer{ctx: ctx})
	var kerberosClient *client.Client
	if m.keytab != nil {
		kerberosClient = client.NewWithKeytab(m.username, m.realm, m.keytab, &conf, transport)
	} else {
		kerberosClient = client.NewWithPassword(m.username, m.realm, m.password, &conf, transport)
	}
	// 每次握手独占票据与刷新任务。返回前结束本轮客户端责任，Kafka 会话只保留验证 broker 所需的密钥。
	defer kerberosClient.Destroy()
	session, request, err := beginKafkaKerberosSession(kerberosClient, m.service+"/"+host)
	if cause := ctx.Err(); cause != nil {
		clear(request)
		if session != nil {
			clear(session.key.KeyValue)
		}
		return nil, nil, cause
	}
	if err != nil {
		clear(request)
		return nil, nil, errKafkaSASLAuthentication
	}
	return session, request, nil
}

// beginKafkaKerberosSession 业务作用：取得原 broker 服务票据并编码 Kafka GSSAPI 首帧。
// 参数说明：
// - authenticated：持有本轮身份和 KDC 传输的 Kerberos 客户端。
// - servicePrincipal：使用实际 Kafka 主机名构造的服务主体。
// 返回：会话及包含 AP-REQ 的首帧。调用者负责在外部边界脱敏失败。
func beginKafkaKerberosSession(authenticated *client.Client, servicePrincipal string) (*kafkaKerberosSession, []byte, error) {
	if err := authenticated.AffirmLogin(); err != nil {
		return nil, nil, err
	}
	ticket, key, err := authenticated.GetServiceTicket(servicePrincipal)
	if err != nil {
		return nil, nil, err
	}
	token, err := spnego.NewKRB5TokenAPREQ(authenticated, ticket, key, []int{
		gssapi.ContextFlagInteg,
		gssapi.ContextFlagConf,
	}, nil)
	if err != nil {
		return nil, nil, err
	}
	request, err := token.Marshal()
	if err != nil {
		return nil, nil, err
	}
	key.KeyValue = slices.Clone(key.KeyValue)
	return &kafkaKerberosSession{key: key}, request, nil
}

// Challenge 业务作用：校验 broker 对本轮服务票据的证明，仅协商 Kafka 可用的无附加 SASL 安全层模式。
// 参数说明：
// - response：broker 返回的 Kerberos GSSAPI 安全层令牌。
// 返回：验证成功时交付最终 SASL 帧。重复挑战、校验失败或不支持的安全层均拒绝。
func (s *kafkaKerberosSession) Challenge(response []byte) (bool, []byte, error) {
	if len(s.key.KeyValue) == 0 {
		return false, nil, errKafkaSASLAuthentication
	}
	key := s.key
	s.key = types.EncryptionKey{}
	defer clear(key.KeyValue)
	var proof gssapi.WrapToken
	if err := proof.Unmarshal(response, true); err != nil {
		return false, nil, errKafkaSASLAuthentication
	}
	valid, err := proof.Verify(key, keyusage.GSSAPI_ACCEPTOR_SEAL)
	if err != nil || !valid || len(proof.Payload) != 4 || proof.Payload[0]&1 == 0 {
		// 使用同一服务票据校验 broker，且只有明确允许 Kafka 原线路承载业务时才完成认证。
		return false, nil, errKafkaSASLAuthentication
	}
	answer, err := gssapi.NewInitiatorWrapToken([]byte{1, 0, 0, 0}, key)
	if err != nil {
		return false, nil, errKafkaSASLAuthentication
	}
	encoded, err := answer.Marshal()
	if err != nil {
		return false, nil, errKafkaSASLAuthentication
	}
	return true, encoded, nil
}

// readKafkaKerberosFile 业务作用：读取有界常规文件并隐藏路径或材料内容，避免把非文件内容作为 Kafka 身份。
// 参数说明：
// - ctx：准备本地材料的取消和期限。
// - path：显式配置的 Kerberos 配置或 keytab 路径。
// 返回：独占字节交给解析方清除；文件不一致、超限或失败时拒绝。
func readKafkaKerberosFile(ctx context.Context, path string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	expected, err := os.Stat(path)
	if err != nil || !expected.Mode().IsRegular() || expected.Size() < 1 || expected.Size() > maxKafkaKerberosFile {
		return nil, ErrConfig
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, ErrConfig
	}
	defer file.Close()
	current, err := file.Stat()
	if err != nil || !current.Mode().IsRegular() || !os.SameFile(expected, current) {
		// 文件在打开期间被替换时不能把另一份身份交给来源。
		return nil, ErrConfig
	}
	body, err := io.ReadAll(io.LimitReader(file, maxKafkaKerberosFile+1))
	if err != nil || len(body) == 0 || len(body) > maxKafkaKerberosFile {
		clear(body)
		return nil, ErrConfig
	}
	if err := ctx.Err(); err != nil {
		clear(body)
		return nil, err
	}
	return body, nil
}
