package naweb

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sync/semaphore"
)

// LegacyAESRuntimeConfig 配置多个旧 AES 路由可以共享的处理预算。
type LegacyAESRuntimeConfig struct {
	Protocol              *LegacyAESProtocol
	MaxConcurrentRequests int
	MaxMemoryBytes        int64
	MaxRequestDuration    time.Duration
}

// LegacyAESRoute 显式为一个 HTTP 路由启用旧 AES 请求及可选响应覆盖。
type LegacyAESRoute struct {
	Runtime         *LegacyAESRuntime
	EncryptResponse bool
}

// LegacyAESRuntime 持有共享容量和显式配置的旧 AES 密钥候选。
type LegacyAESRuntime struct {
	state *legacyAESRuntimeState
}

type legacyAESRuntimeState struct {
	protocol      LegacyAESProtocol
	duration      time.Duration
	requests      chan struct{}
	memory        *semaphore.Weighted
	requestWeight int64
	duplexWeight  int64
}

// DefaultLegacyAESRuntimeConfig 返回旧 AES 兼容的默认端点预算。
//
// 业务作用：提供可以直接审计的请求数、同时在场内存和端到端时限。
// 参数说明: 无。
// 返回：返回预算默认值，协议须由宿主显式补充。
func DefaultLegacyAESRuntimeConfig() LegacyAESRuntimeConfig {
	return LegacyAESRuntimeConfig{
		MaxConcurrentRequests: 16,
		MaxMemoryBytes:        128 << 20,
		MaxRequestDuration:    5 * time.Second,
	}
}

// NewLegacyAESRuntime 构造明确启用历史 AES 的共享运行时。
//
// 业务作用：扣住实际在场请求所需的容量，直到密码运算、业务和响应发布退出。
// 参数说明:
//   - config：指定历史协议实例及不相互矛盾的资源限制。
//
// 返回：参数有效时返回运行时；缺失协议、无界或不足的容量返回配置错误。
func NewLegacyAESRuntime(config LegacyAESRuntimeConfig) (*LegacyAESRuntime, error) {
	if config.Protocol == nil || config.Protocol.active == nil || config.Protocol.active.algorithm != legacyCryptoAES ||
		config.MaxConcurrentRequests < 1 || config.MaxConcurrentRequests > 1024 ||
		config.MaxRequestDuration < time.Millisecond || config.MaxRequestDuration > 24*time.Hour {
		return nil, ErrLegacyCryptoConfig
	}
	protocol := *config.Protocol
	limits := protocol.limits
	// 同时计入 HTTP 原正文、信封解析、密码转换和隔离的业务响应，不跨请求借用明文空间。
	request := 5*int64(limits.MaxRequestEnvelopeBytes) + 3*int64(limits.MaxRequestCiphertextBytes) + 2*int64(limits.MaxRequestPlaintextBytes)
	response := 2*int64(limits.MaxResponseEnvelopeBytes) + 3*int64(limits.MaxResponseCiphertextBytes) + 4*int64(limits.MaxResponsePlaintextBytes)
	if config.MaxMemoryBytes < request+response {
		return nil, ErrLegacyCryptoConfig
	}
	return &LegacyAESRuntime{
		state: &legacyAESRuntimeState{
			protocol:      protocol,
			duration:      config.MaxRequestDuration,
			requests:      make(chan struct{}, config.MaxConcurrentRequests),
			memory:        semaphore.NewWeighted(config.MaxMemoryBytes),
			requestWeight: request,
			duplexWeight:  request + response,
		},
	}, nil
}

// prepare 将旧 AES 计划绑定到原 HTTP 业务入口。
//
// 业务作用：在确立路由前核对实际密钥资格、媒体合同和响应方法。
// 参数说明:
//   - route：已冻结的方法、请求媒体和业务模板。
//   - next：取得解码后请求的原业务链。
//
// 返回：有效时返回等待授权调用的私有 handler，非法时不交付任何路由。
func (policy LegacyAESRoute) prepare(route Route, next http.Handler) (http.Handler, error) {
	if policy.Runtime == nil || policy.Runtime.state == nil || next == nil ||
		(policy.EncryptResponse && route.Method == http.MethodHead) {
		return nil, ErrLegacyCryptoConfig
	}
	if route.Consumes != "" {
		media, parameters, err := parseMediaDeclaration(route.Consumes)
		if err != nil || media != "application/json" || len(parameters) != 0 {
			return nil, ErrLegacyCryptoConfig
		}
	}
	state := policy.Runtime.state
	active := state.protocol.active
	// 活动密钥在启动时必须有实际使用资格，历史只读密钥不能代替当前路由合同。
	if !active.usableAt(time.Now()) || active.used.Load() >= active.maxInvocations {
		return nil, ErrLegacyCryptoConfig
	}
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		state.serve(writer, request, policy.EncryptResponse, next)
	}), nil
}

// serve 在已经授权的 HTTP 路径上执行严格的旧 AES 信封。
//
// 业务作用：在原处理真实退出前持有请求容量，且业务只能取得完整业务 JSON。
// 参数说明:
//   - writer：当前网络响应出口。
//   - request：原已授权 HTTP 请求。
//   - encryptResponse：是否将业务响应 data 置入旧协议密文。
//   - next：原媒体检查及业务链。
//
// 返回：成功时执行一次业务，拒绝或响应封装失败时只发送固定公开错误。
func (state *legacyAESRuntimeState) serve(writer http.ResponseWriter, request *http.Request, encryptResponse bool, next http.Handler) {
	if status := legacyAESHeaderStatus(request.Header); status != 0 {
		writeLegacyAESProblem(writer, status)
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), state.duration)
	defer cancel()
	select {
	case state.requests <- struct{}{}:
		defer func() {
			<-state.requests
		}()
	default:
		writeLegacyAESProblem(writer, http.StatusServiceUnavailable)
		return
	}
	weight := state.requestWeight
	if encryptResponse {
		weight = state.duplexWeight
	}
	// 读取前保留实际所需空间，调用取消后仍由原调用清理并释放资源。
	if ctx.Err() != nil || !state.memory.TryAcquire(weight) {
		writeLegacyAESProblem(writer, http.StatusServiceUnavailable)
		return
	}
	defer state.memory.Release(weight)
	raw, status := readCryptoEnvelope(ctx, writer, request, state.protocol.limits.MaxRequestEnvelopeBytes)
	if status != 0 {
		writeLegacyAESProblem(writer, status)
		return
	}
	defer clear(raw)
	plaintext, exchange, err := state.protocol.OpenRequest(raw, time.Now())
	if err != nil {
		switch {
		case errors.Is(err, ErrLegacyCryptoLimit):
			status = http.StatusRequestEntityTooLarge
		case errors.Is(err, ErrLegacyCryptoKey):
			status = http.StatusServiceUnavailable
		default:
			status = http.StatusBadRequest
		}
		writeLegacyAESProblem(writer, status)
		return
	}
	defer clear(plaintext)
	if ctx.Err() != nil {
		writeLegacyAESProblem(writer, http.StatusServiceUnavailable)
		return
	}
	business := cryptoJSONRequest(request, ctx, plaintext)
	if encryptResponse {
		writeLegacyAESResponse(writer, business, exchange, next)
		return
	}
	next.ServeHTTP(writer, business)
}

// legacyAESHeaderStatus 验证旧 AES 信封所需的唯一媒体及传输声明。
//
// 业务作用：按历史 JSON 媒体兼容 charset，同时阻止编码叠加和独立 HTTP 幂等声明。
// 参数说明:
//   - headers：原 HTTP 请求头。
//
// 返回：格式有效时返回零，否则返回公开拒绝状态。
func legacyAESHeaderStatus(headers http.Header) int {
	values, present, err := metadataHeader(headers, "Content-Type", 1, 4096)
	if err != nil || !present || len(values) != 1 {
		return http.StatusUnsupportedMediaType
	}
	media, _, _ := strings.Cut(values[0], ";")
	if !strings.EqualFold(strings.TrimSpace(media), LegacyCryptoMediaType) {
		return http.StatusUnsupportedMediaType
	}
	if _, hasKey, err := metadataHeader(headers, "Idempotency-Key", 1, 190); hasKey || err != nil {
		return http.StatusBadRequest
	}
	encoding, encoded, err := metadataHeader(headers, "Content-Encoding", 1, 64)
	if err != nil || (encoded && (len(encoding) != 1 || !strings.EqualFold(encoding[0], "identity"))) {
		return http.StatusUnsupportedMediaType
	}
	return 0
}

// writeLegacyAESResponse 隔离并封装需要旧 AES 响应的业务结果。
//
// 业务作用：真实业务完成且 data 封装成功后才发布业务头和状态。
// 参数说明:
//   - writer：当前网络响应出口。
//   - request：已解码且仍受原期限约束的业务请求。
//   - exchange：持有实际打开原请求的同一密钥。
//   - next：生成 BaseResponse 的原业务链。
//
// 返回：成功发布完整信封；业务异常、超时或封装失败时只发布固定故障。
func writeLegacyAESResponse(writer http.ResponseWriter, request *http.Request, exchange *LegacyAESExchange, next http.Handler) {
	capture := &cryptoResponseCapture{
		header: make(http.Header),
		limit:  exchange.limits.MaxResponsePlaintextBytes,
	}
	defer func() {
		clear(capture.body)
	}()
	// 业务写入私有缓冲，原 key 失效或业务失败时不会发布已写入的部分明文。
	if !runCryptoHandler(capture, request, next) || capture.failed || request.Context().Err() != nil {
		writeLegacyAESProblem(writer, http.StatusServiceUnavailable)
		return
	}
	body, err := exchange.SealResponse(capture.body, time.Now())
	if err != nil || request.Context().Err() != nil {
		writeLegacyAESProblem(writer, http.StatusServiceUnavailable)
		return
	}
	copyCryptoResponseHeaders(writer.Header(), capture.frozen)
	writeCryptoWire(writer, capture.status, LegacyCryptoMediaType, body)
}

// writeLegacyAESProblem 发送历史 AES 路由的公开失败结果。
//
// 业务作用：使用固定业务响应骨架交付安全失败，保护原业务和密码诊断。
// 参数说明:
//   - writer：当前网络响应出口。
//   - status：由当前路由验证阶段确定的 HTTP 状态。
//
// 返回：发送无业务正文的 JSON，避免缓存及二次变换。
func writeLegacyAESProblem(writer http.ResponseWriter, status int) {
	body := []byte(`{"code":` + strconv.Itoa(status) + `,"msg":"安全请求处理失败"}`)
	writeCryptoWire(writer, status, LegacyCryptoMediaType, body)
}
