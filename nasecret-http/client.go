// Package nasecret_http 构造固定同代材料的出站 HTTPS 客户端。
package nasecret_http

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"nasa/nabase/httpclient"
	"nasa/nasecret"
)

var (
	// ErrTLSHTTPConfig 表示参与方、材料引用或 HTTP 预算不合法。
	ErrTLSHTTPConfig = errors.New("nasecret-http: invalid client configuration")
	// ErrTLSHTTPMaterial 表示原快照中没有可供当前客户端使用的材料。
	ErrTLSHTTPMaterial = errors.New("nasecret-http: unavailable TLS material")
	// ErrTLSHTTPIdentity 表示证书链或私钥不构成客户端身份。
	ErrTLSHTTPIdentity = errors.New("nasecret-http: invalid TLS client identity")
	// ErrTLSHTTPTrust 表示配置的独立信任集合不能解析。
	ErrTLSHTTPTrust = errors.New("nasecret-http: invalid TLS trust bundle")
)

// TLSIdentityRef 指向同一材料快照内的证书链与独立未加密私钥。
type TLSIdentityRef struct {
	CertificateChain string
	PrivateKey       string
}

// TLSHTTPClientConfig 固定参与方身份、可选客户端证书、信任包及调用预算。
type TLSHTTPClientConfig struct {
	ParticipantID  string
	Identity       *TLSIdentityRef
	Trust          string
	RequestTimeout time.Duration
	// MaxBodyBytes 同时限定请求和响应正文，零值保留缺省预算。
	MaxBodyBytes int
}

// TLSHTTPClientSnapshot 拥有某一代的私有 HTTPS 池和独立的业务调用句柄。
type TLSHTTPClientSnapshot struct {
	generation uint64
	client     *httpclient.Client
	business   httpclient.Client
}

// DefaultTLSHTTPClientConfig 业务作用：为独立 TLS HTTP 客户端提供统一的初始请求期限。
// 参数说明：
// - participantID：用于显式选择和轮换注册的稳定身份。
// 返回：十秒预算及标准系统信任，宿主可再指定同代客户端或私有信任材料。
func DefaultTLSHTTPClientConfig(participantID string) TLSHTTPClientConfig {
	return TLSHTTPClientConfig{
		ParticipantID:  participantID,
		RequestTimeout: 10 * time.Second,
	}
}

// PrepareTLSHTTPClient 业务作用：把同代材料验证并构造为 HTTPS-only 的独立出站能力，业务使用前即可整体拒绝坏候选。
// 参数说明：
// - ctx：实际材料复制、解析及交付的共同期限。
// - snapshot：本次使用的确切秘密代次；函数只取得临时材料副本。
// - config：固定参与方、身份、信任包及有界请求期限和正文预算。
// 返回：独立客户端及明确代次。构造时不拨号，失败不交付部分候选。
func PrepareTLSHTTPClient(ctx context.Context, snapshot *nasecret.SecretSnapshot, config TLSHTTPClientConfig) (*TLSHTTPClientSnapshot, error) {
	if ctx == nil || snapshot == nil || !validTLSHTTPConfig(config) {
		return nil, ErrTLSHTTPConfig
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	original := *snapshot
	state := original.Snapshot()
	if state.Generation == 0 || state.Destroyed {
		return nil, ErrTLSHTTPMaterial
	}
	identity, err := prepareTLSHTTPIdentity(ctx, &original, config.Identity)
	if err != nil {
		return nil, err
	}
	roots, err := prepareTLSHTTPTrust(ctx, &original, config.Trust)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		// 取消发生在材料处理期间时不再创建实际候选池。
		return nil, err
	}
	if original.Snapshot().Destroyed {
		return nil, ErrTLSHTTPMaterial
	}
	options := httpclient.DefaultConfig()
	options.Timeout = config.RequestTimeout
	if config.MaxBodyBytes != 0 {
		options.MaxRequestBytes = config.MaxBodyBytes
		options.MaxResponseBytes = config.MaxBodyBytes
	}
	client, err := httpclient.NewOwnedHTTPSClient(options, httpclient.DefaultTransportConfig(), roots, identity)
	if err != nil {
		return nil, ErrTLSHTTPConfig
	}
	business, err := client.BorrowWithAdmission(func(context.Context) error {
		return nil
	})
	if err != nil {
		// 原池尚未交付给调用方，准备失败由本函数收回实际责任。
		_ = client.Close(context.Background())
		return nil, ErrTLSHTTPConfig
	}
	if err := ctx.Err(); err != nil {
		// 配置池所需的时间也计入准备期限，迟到候选必须在本次返回前收回。
		_ = client.Close(context.Background())
		return nil, err
	}
	return &TLSHTTPClientSnapshot{
		generation: state.Generation,
		client:     client,
		business:   *business,
	}, nil
}

// validTLSHTTPConfig 业务作用：在拷贝材料前验证其用途及 HTTP 调用预算。
// 参数说明：
// - config：宿主给出的原客户端声明。
// 返回：参与方及全部引用均为允许的身份，期限和正文容量符合 HTTPS 客户端边界时为真。
func validTLSHTTPConfig(config TLSHTTPClientConfig) bool {
	if !validTLSHTTPID(config.ParticipantID) || config.RequestTimeout <= 0 || config.RequestTimeout > httpclient.MaxTimeout ||
		config.MaxBodyBytes < 0 || config.MaxBodyBytes > httpclient.MaxHTTPSBodyBytes {
		return false
	}
	if config.Identity != nil && (!validTLSHTTPID(config.Identity.CertificateChain) || !validTLSHTTPID(config.Identity.PrivateKey)) {
		return false
	}
	return config.Trust == "" || validTLSHTTPID(config.Trust)
}

// validTLSHTTPID 业务作用：保护公开参与方和 TLS 材料引用的平面身份域。
// 参数说明：
// - id：本组件的原身份或材料引用。
// 返回：1 至 64 字节内的 ASCII 字母数字、连字符、下划线或点，独立点不建立材料访问资格。
func validTLSHTTPID(id string) bool {
	if len(id) == 0 || len(id) > 64 || id == "." || id == ".." {
		return false
	}
	for index := 0; index < len(id); index++ {
		value := id[index]
		if !(value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' || value >= '0' && value <= '9' ||
			value == '-' || value == '_' || value == '.') {
			return false
		}
	}
	return true
}

// Generation 业务作用：交付本池真正使用的材料代次，供一个业务请求关联同代配置。
// 参数说明: 无。
// 返回：构造时冻结的正代号，零值表示客户端尚未构造。
func (s *TLSHTTPClientSnapshot) Generation() uint64 {
	if s == nil {
		return 0
	}
	return s.generation
}

// Client 业务作用：为同一个固定代次交付可用于普通请求和类型化辅助方法的 HTTPS 句柄。
// 参数说明: 无。
// 返回：业务句柄独立副本，共享原池但不取得退役权；未构造时返回 nil。
func (s *TLSHTTPClientSnapshot) Client() *httpclient.Client {
	if s == nil || s.client == nil {
		return nil
	}
	client := s.business
	return &client
}

// Close 业务作用：关闭这个材料代次的原池，并等待已经接纳的实际请求。
// 参数说明：
// - ctx：本次清理等待范围，不撤销背景关闭责任。
// 返回：实际关闭结果。一个代次的关闭不改变其它客户端。
func (s *TLSHTTPClientSnapshot) Close(ctx context.Context) error {
	if s == nil || s.client == nil {
		return ErrTLSHTTPConfig
	}
	return s.client.Close(ctx)
}

// String 业务作用：以不含安全材料的类型和代次诊断 HTTPS 客户端。
// 参数说明: 无。
// 返回：只显示材料代次的固定摘要。
func (s TLSHTTPClientSnapshot) String() string {
	return fmt.Sprintf("nasecret-http.TLSHTTPClientSnapshot(generation=%d)", s.generation)
}

// GoString 业务作用：使详细格式化保持相同的 TLS 材料隐私边界。
// 参数说明: 无。
// 返回：与普通格式化相同的安全摘要。
func (s TLSHTTPClientSnapshot) GoString() string {
	return s.String()
}

// LogValue 业务作用：结构化日志只观察原代次，保持主体身份和信任材料私有。
// 参数说明: 无。
// 返回：由代次组成的固定字段集合。
func (s TLSHTTPClientSnapshot) LogValue() slog.Value {
	return slog.GroupValue(slog.Uint64("generation", s.generation))
}
