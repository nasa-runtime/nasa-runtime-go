package nasaga_runtime

import (
	"crypto/hmac"
	"encoding/hex"
	"errors"
	"math"
	"net/http"
	"strconv"
	"time"

	"nasa/nabudget"
)

var (
	// ErrParticipantHTTPUnauthorized 表示请求未取得当前命令路由的认证资格。
	ErrParticipantHTTPUnauthorized = errors.New("nasaga: participant HTTP authentication rejected")
	// ErrParticipantHTTPReplay 表示同一发布者已确认占用这次签名的 nonce。
	ErrParticipantHTTPReplay = errors.New("nasaga: participant HTTP nonce already claimed")
)

// ParticipantHTTPAuthConfig 固定 HTTP 命令路径、受信协调端凭据和共享重放账本。
type ParticipantHTTPAuthConfig struct {
	BasePath     string
	Credentials  []*HTTPSigner
	MaxClockSkew time.Duration
	Replay       *ParticipantHTTPReplayStore
}

// ParticipantHTTPAuthenticator 验证 HTTP 命令签名，并在真实共享数据库确认一次性授权。
type ParticipantHTTPAuthenticator struct {
	path        string
	credentials map[string]HTTPSigner
	skewMillis  int64
	replay      ParticipantHTTPReplayStore
}

// NewParticipantHTTPAuthenticator 业务作用：把一组协调端身份独立绑定到参与方的 HTTP 命令入口。
// 参数说明：
// - config：规范 Saga 基础路径、非空凭据清单、正整数毫秒偏差及已初始化的共享账本。
// 返回：复制绑定冻结配置后的认证器；缺少共享账本、重复身份或非法路由时拒绝启用。
func NewParticipantHTTPAuthenticator(config ParticipantHTTPAuthConfig) (*ParticipantHTTPAuthenticator, error) {
	if !validCapabilityBasePath(config.BasePath) || config.MaxClockSkew < time.Millisecond || config.MaxClockSkew%time.Millisecond != 0 ||
		config.Replay == nil || config.Replay.sql.claim == "" || len(config.Credentials) == 0 {
		return nil, ErrAuthConfiguration
	}
	credentials := make(map[string]HTTPSigner, len(config.Credentials))
	for _, credential := range config.Credentials {
		if credential == nil || credential.maximum <= 0 || !validStructured(credential.producer) {
			return nil, ErrAuthConfiguration
		}
		if _, exists := credentials[credential.producer]; exists {
			return nil, ErrAuthConfiguration
		}
		credentials[credential.producer] = *credential
	}
	return &ParticipantHTTPAuthenticator{
		path:        config.BasePath + "/commands",
		credentials: credentials,
		skewMillis:  config.MaxClockSkew.Milliseconds(),
		replay:      *config.Replay,
	}, nil
}

// Authenticate 业务作用：在解析或派发命令前复验原始签名，并等待跨副本唯一 nonce 的持久确认。
// 参数说明：
// - budget：从 HTTP 入口开始固定的同一总预算。
// - path：监听器观察到的实际原始路径，不含 query。
// - headers：包含 producer、timestamp、nonce 和 signature 的原始请求头。
// - body：经入口限长后未经重编码的完整正文。
// 返回：验证和持久占用都成功时返回原协调端身份。认证、重复、数据库不可用或提交未知时没有身份。
func (a *ParticipantHTTPAuthenticator) Authenticate(budget *nabudget.RequestBudget, path string, headers http.Header, body []byte) (string, error) {
	if a == nil || a.replay.sql.claim == "" || budget == nil || budget.Check() != nil {
		return "", ErrParticipantReplayStore
	}
	if path != a.path {
		return "", ErrParticipantHTTPUnauthorized
	}
	producer := singleSagaHTTPHeader(headers, ProducerHeader)
	credential, allowed := a.credentials[producer]
	if !allowed || len(body) > credential.maximum {
		return "", ErrParticipantHTTPUnauthorized
	}
	nonce := singleSagaHTTPHeader(headers, NonceHeader)
	signature := singleSagaHTTPHeader(headers, SignatureHeader)
	timestamp, err := strconv.ParseInt(singleSagaHTTPHeader(headers, TimestampHeader), 10, 64)
	if err != nil || timestamp < 0 || !lowerHex(nonce, 32) || !lowerHex(signature, 64) {
		return "", ErrParticipantHTTPUnauthorized
	}
	now := time.Now().UnixMilli()
	if now < 0 {
		return "", ErrParticipantReplayStore
	}
	// 以闭区间验证签名窗口，同时拒绝无法精确持久保存的结束时间。
	difference := timestamp - now
	if difference > a.skewMillis || difference < -a.skewMillis || timestamp > math.MaxInt64-a.skewMillis {
		return "", ErrParticipantHTTPUnauthorized
	}
	hexSignature, _ := hex.DecodeString(signature)
	if !hmac.Equal(credential.messageMAC(path, timestamp, nonce, body), hexSignature) {
		return "", ErrParticipantHTTPUnauthorized
	}
	// 按签名时刻计算重放保留期。提前到达仍合法的签名不能因本地接收时刻落后而提前释放占用。
	claimed, err := a.replay.claim(budget.Context(), producer, nonce, now, timestamp+a.skewMillis)
	if err != nil || budget.Check() != nil {
		return "", ErrParticipantReplayStore
	}
	if !claimed {
		return "", ErrParticipantHTTPReplay
	}
	return producer, nil
}

// String 业务作用：让普通诊断格式化不展开入站认证的密钥与账本配置。
// 参数说明: 无。
// 返回：固定安全摘要。
func (a *ParticipantHTTPAuthenticator) String() string {
	return "nasaga.ParticipantHTTPAuthenticator"
}

// GoString 业务作用：让详细诊断格式化使用同一脱敏投影。
// 参数说明: 无。
// 返回：固定安全摘要。
func (a *ParticipantHTTPAuthenticator) GoString() string {
	return a.String()
}

// singleSagaHTTPHeader 业务作用：避免重复认证头在代理与应用之间被解释为不同签名主体或时间。
// 参数说明：
// - headers：收到的原请求头。
// - name：协议规定的单值认证头名称。
// 返回：恰好一个头值时返回该值，缺失或重复时返回空值供认证拒绝。
func singleSagaHTTPHeader(headers http.Header, name string) string {
	values := headers.Values(name)
	if len(values) != 1 {
		return ""
	}
	return values[0]
}
