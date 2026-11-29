package naweb

import (
	"context"
	"net/http"
	"reflect"
	"time"

	"golang.org/x/sync/semaphore"
	"nasa/nalog"
)

const maxModernCryptoBodyBytes = 64 << 20

// ModernCryptoRuntimeConfig 定义全部端点共同使用的密钥、重放和资源限额。
type ModernCryptoRuntimeConfig struct {
	Keys                      *ModernCryptoKeyRegistry
	Replay                    ModernCryptoReplayGuard
	RequestWire               ModernCryptoWireLimits
	ResponseWire              ModernCryptoWireLimits
	MaxRequestPlaintextBytes  int
	MaxResponsePlaintextBytes int
	MaxJSONDepth              int
	MaxConcurrentRequests     int
	MaxMemoryBytes            int64
	MaxRequestDuration        time.Duration
	ClockPastWindow           time.Duration
	ClockFutureSkew           time.Duration
	ReplayTTL                 time.Duration
	ReplayTimeout             time.Duration
}

// ModernCryptoRoute 选择固定路由密钥域、audience、租户来源和响应方向。
// FixedTenant 为空时只从已授权请求的认证主体读取原租户。
type ModernCryptoRoute struct {
	KeyScope        string
	Audience        string
	FixedTenant     string
	EncryptResponse bool
}

// ModernCryptoRuntime 是共享有界密码处理权威，不拥有密钥环或重放后端的关闭生命周期。
type ModernCryptoRuntime struct {
	state *modernCryptoRuntimeState
}

type modernCryptoRuntimeState struct {
	config        ModernCryptoRuntimeConfig
	requests      chan struct{}
	memory        *semaphore.Weighted
	requestWeight int64
	duplexWeight  int64
	events        [modernCryptoEventCount]nalog.EventGate
}

// DefaultModernCryptoRuntimeConfig 业务作用：提供适合普通 JSON 业务的已协调资源与时间限额。
// 参数说明: 无。
// 返回：缺少业务密钥与重放后端的可配置默认值，二者必须由宿主显式补充。
func DefaultModernCryptoRuntimeConfig() ModernCryptoRuntimeConfig {
	return ModernCryptoRuntimeConfig{
		RequestWire: ModernCryptoWireLimits{
			MaxEnvelopeBytes:   1_100_000,
			MaxCiphertextBytes: 786_432,
			MaxStringBytes:     1_100_000,
		},
		ResponseWire: ModernCryptoWireLimits{
			MaxEnvelopeBytes:   2_097_152,
			MaxCiphertextBytes: 1_572_864,
			MaxStringBytes:     2_097_152,
		},
		MaxRequestPlaintextBytes:  524_288,
		MaxResponsePlaintextBytes: 1_048_576,
		MaxJSONDepth:              64,
		MaxConcurrentRequests:     16,
		MaxMemoryBytes:            128 << 20,
		MaxRequestDuration:        5 * time.Second,
		ClockPastWindow:           60 * time.Second,
		ClockFutureSkew:           5 * time.Second,
		ReplayTTL:                 70 * time.Second,
		ReplayTimeout:             time.Second,
	}
}

// NewModernCryptoRuntime 业务作用：冻结路由共用的密钥环、必须占位的重放策略和实际资源上限。
// 参数说明：
// - config：已构造的密钥、重放来源及上下相容的字节、并发与时限配置。
// 返回：可供多个路由共享的有界运行时；任何矛盾配置均拒绝，本步骤不进行后端 I/O。
func NewModernCryptoRuntime(config ModernCryptoRuntimeConfig) (*ModernCryptoRuntime, error) {
	if config.Keys == nil || config.Keys.state == nil || !validModernCryptoReplayGuard(config.Replay) ||
		!config.RequestWire.valid() || !config.ResponseWire.valid() ||
		config.RequestWire.MaxEnvelopeBytes > maxModernCryptoBodyBytes || config.ResponseWire.MaxEnvelopeBytes > maxModernCryptoBodyBytes ||
		config.MaxRequestPlaintextBytes < 1 || config.MaxRequestPlaintextBytes > config.RequestWire.MaxCiphertextBytes-modernCryptoTagBytes ||
		config.MaxResponsePlaintextBytes < 1 || config.MaxResponsePlaintextBytes > config.ResponseWire.MaxCiphertextBytes-modernCryptoTagBytes ||
		config.MaxJSONDepth < 1 || config.MaxJSONDepth > 128 || config.MaxConcurrentRequests < 1 || config.MaxConcurrentRequests > 1024 {
		return nil, ErrModernCryptoConfig
	}
	if config.MaxRequestDuration < time.Millisecond || config.MaxRequestDuration > maxModernCryptoReplayTTL ||
		config.ReplayTimeout < time.Millisecond || config.ReplayTimeout > config.MaxRequestDuration ||
		config.ClockPastWindow < 0 || config.ClockPastWindow > maxModernCryptoReplayTTL ||
		config.ClockFutureSkew < 0 || config.ClockFutureSkew > maxModernCryptoReplayTTL ||
		config.ReplayTTL > maxModernCryptoReplayTTL || config.ReplayTTL < config.ClockPastWindow+config.ClockFutureSkew+config.MaxRequestDuration {
		return nil, ErrModernCryptoConfig
	}
	// 在读取正文之前为可能同时存在的原信封、解码存储、响应缓冲和序列化表示保留上限。
	request := 5*int64(config.RequestWire.MaxEnvelopeBytes) + int64(config.RequestWire.MaxCiphertextBytes) + int64(config.MaxRequestPlaintextBytes)
	response := 3*int64(config.ResponseWire.MaxEnvelopeBytes) + 2*int64(config.MaxResponsePlaintextBytes) + int64(config.ResponseWire.MaxCiphertextBytes)
	if config.MaxMemoryBytes < request+response {
		return nil, ErrModernCryptoConfig
	}
	keys := *config.Keys
	config.Keys = &keys
	// 捕获内置后端的原句柄，宿主重赋外层变量不会把现有请求迁移到新的占位域。
	switch backend := config.Replay.(type) {
	case *MemoryModernCryptoReplayGuard:
		if backend.state == nil {
			return nil, ErrModernCryptoConfig
		}
		original := *backend
		config.Replay = &original
	case *RedisModernCryptoReplayGuard:
		if backend.client == nil {
			return nil, ErrModernCryptoConfig
		}
		original := *backend
		config.Replay = &original
	}
	return &ModernCryptoRuntime{
		state: &modernCryptoRuntimeState{
			config:        config,
			requests:      make(chan struct{}, config.MaxConcurrentRequests),
			memory:        semaphore.NewWeighted(config.MaxMemoryBytes),
			requestWeight: request,
			duplexWeight:  request + response,
		},
	}, nil
}

// Readiness 业务作用：以独立有界操作确认当前共享重放后端能执行端点必需的原子占位。
// 参数说明：
// - ctx：宿主探测的上游截止上下文。
// 返回：实际后端确认时返回空值；探测结果不替代后续请求的独立占位。
func (runtime *ModernCryptoRuntime) Readiness(ctx context.Context) error {
	if runtime == nil || runtime.state == nil || ctx == nil {
		return ErrModernCryptoConfig
	}
	state := runtime.state
	config := state.config
	check, cancel := context.WithTimeout(ctx, config.ReplayTimeout)
	defer cancel()
	if err := config.Replay.Readiness(check); err != nil || check.Err() != nil {
		state.observe(ctx, modernCryptoReadinessEvent, false)
		return ErrModernCryptoReplayBackend
	}
	state.observe(ctx, modernCryptoReadinessEvent, true)
	if check.Err() != nil {
		return ErrModernCryptoReplayBackend
	}
	return nil
}

// validModernCryptoReplayGuard 业务作用：在装配期拒绝携带空指针的重放接口，避免首次真实请求才发现缺少后端。
// 参数说明：
// - guard：宿主交付的重放实现。
// 返回：包含可调用实现时为 true。
func validModernCryptoReplayGuard(guard ModernCryptoReplayGuard) bool {
	if guard == nil {
		return false
	}
	value := reflect.ValueOf(guard)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
		return !value.IsNil()
	default:
		return true
	}
}

// prepare 业务作用：在授权 router 开放之前固定路由方向与密钥域，并核对当前有可用 active 的候选环。
// 参数说明：
// - route：宿主固定的密钥域、audience、租户来源和方向。
// - endpoint：实际安装到 router 的固定方法和业务媒体声明。
// - stats：同一静态路由的固定统计槽。
// - next：请求解密后的现有媒体与业务处理链。
// 返回：独立有界处理入口；错误不会安装任何部分路由。
func (runtime *ModernCryptoRuntime) prepare(route ModernCryptoRoute, endpoint Route, stats *cryptoRouteMetrics, next http.Handler) (http.Handler, error) {
	if runtime == nil || runtime.state == nil || !validModernCryptoScope(route.KeyScope) || !validModernCryptoScope(route.Audience) ||
		(route.FixedTenant != "" && !validModernCryptoScope(route.FixedTenant)) || (route.EncryptResponse && endpoint.Method == http.MethodHead) || stats == nil || next == nil {
		return nil, ErrModernCryptoConfig
	}
	if endpoint.Consumes != "" {
		media, parameters, err := parseMediaDeclaration(endpoint.Consumes)
		if err != nil || media != "application/json" || len(parameters) != 0 {
			return nil, ErrModernCryptoConfig
		}
	}
	state := runtime.state
	current := state.config.Keys.state.snapshot.Load()
	if current == nil {
		return nil, ErrModernCryptoConfig
	}
	now := time.Now()
	for id, ring := range current.rings {
		if id.scope == route.KeyScope && (route.FixedTenant == "" || id.tenant == route.FixedTenant) && ring.active.usableAt(now) && ring.active.history.used.Load() < ring.active.config.MaxInvocations {
			return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				state.serveRoute(writer, request, route, stats, next)
			}), nil
		}
	}
	return nil, ErrModernCryptoConfig
}
