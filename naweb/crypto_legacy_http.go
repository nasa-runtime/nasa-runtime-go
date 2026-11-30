package naweb

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/semaphore"
)

// LegacyCryptoRuntimeConfig 配置多个历史密码路由可以共享的处理预算。
type LegacyCryptoRuntimeConfig struct {
	Protocol              *LegacyCryptoProtocol
	MaxConcurrentRequests int
	MaxMemoryBytes        int64
	MaxRequestDuration    time.Duration
	// Generation 是首个协议快照代次，零值使用 1。
	Generation uint64
}

// LegacyAESRuntimeConfig 是旧 AES 路由共享的运行时配置。
type LegacyAESRuntimeConfig = LegacyCryptoRuntimeConfig

// LegacyAESRoute 显式为一个 HTTP 路由选择旧 AES 密码方向。
type LegacyAESRoute struct {
	Runtime         *LegacyAESRuntime
	EncryptResponse bool
	// ResponseOnly 保留业务的原明文请求，只用当前密钥封装响应。
	ResponseOnly  bool
	DisableHeader *LegacyDisableHeaderCondition
}

// LegacyRSARoute 显式为一个 HTTP 路由声明旧 RSA 或 RSA_AES 请求和响应方向。
type LegacyRSARoute struct {
	Runtime         *LegacyRSARuntime
	EncryptResponse bool
	// ResponseOnly 保留业务的原明文请求，只用当前私钥封装响应。
	ResponseOnly  bool
	DisableHeader *LegacyDisableHeaderCondition
}

// LegacyAESRuntime 持有共享容量和显式配置的旧 AES 密钥候选。
type LegacyAESRuntime struct {
	state *legacyCryptoRuntimeState
}

// LegacyRSARuntime 持有获准执行的旧 RSA 或 RSA_AES 协议及其共享容量。
type LegacyRSARuntime struct {
	state *legacyCryptoRuntimeState
}

type legacyCryptoRuntimeState struct {
	snapshot       atomic.Pointer[legacyCryptoSnapshot]
	keyMu          sync.Mutex
	keyHistory     map[legacyCryptoKeyIdentity]legacyCryptoKeyRecord
	duration       time.Duration
	requests       chan struct{}
	memory         *semaphore.Weighted
	requestWeight  int64
	responseWeight int64
	events         cryptoEventLog
}

type legacyCryptoRoute struct {
	state           *legacyCryptoRuntimeState
	decryptRequest  bool
	encryptResponse bool
	disable         *legacyDisableHeaderState
}

// DefaultLegacyAESRuntimeConfig 返回旧 AES 兼容的默认端点预算。
//
// 业务作用：提供可以直接审计的请求数、同时在场内存和端到端时限。
// 参数说明: 无。
// 返回：返回预算默认值，协议须由宿主显式补充。
func DefaultLegacyAESRuntimeConfig() LegacyAESRuntimeConfig {
	return DefaultLegacyCryptoRuntimeConfig()
}

// DefaultLegacyCryptoRuntimeConfig 返回历史密码 HTTP 路由的默认端点预算。
//
// 业务作用：建立请求数、在场内存和端到端时限默认值。
// 参数说明: 无。
// 返回：返回预算默认值，协议须由宿主显式补充。
func DefaultLegacyCryptoRuntimeConfig() LegacyCryptoRuntimeConfig {
	return LegacyCryptoRuntimeConfig{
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
	state, err := newLegacyCryptoRuntime(config, false)
	if err != nil {
		return nil, err
	}
	return &LegacyAESRuntime{state: state}, nil
}

// NewLegacyRSARuntime 构造获准执行的旧 RSA HTTP 运行时。
//
// 业务作用：将已通过双重授权的固定协议装配到共享的请求和内存容量。
// 参数说明:
//   - config：由 NewLegacyRSAProtocol 构造的历史协议及共享预算。
//
// 返回：RSA 或 RSA_AES 协议有效且容量充足时返回运行时，其它配置拒绝。
func NewLegacyRSARuntime(config LegacyCryptoRuntimeConfig) (*LegacyRSARuntime, error) {
	state, err := newLegacyCryptoRuntime(config, true)
	if err != nil {
		return nil, err
	}
	return &LegacyRSARuntime{state: state}, nil
}

// newLegacyCryptoRuntime 为指定历史算法族构造请求资源所有者。
//
// 业务作用：保护完整 JSON 处理的资源责任，并保证一个运行时只能归属一个明确的启用入口。
// 参数说明:
//   - config：已通过启用审核的协议及容量。
//   - rsa：声明此入口是否只允许 RSA 算法族。
//
// 返回：协议和容量有效时返回共享内部状态，其余配置返回固定错误。
func newLegacyCryptoRuntime(config LegacyCryptoRuntimeConfig, rsa bool) (*legacyCryptoRuntimeState, error) {
	if config.Protocol == nil || config.Protocol.active == nil ||
		(config.Protocol.active.algorithm != legacyCryptoAES) != rsa ||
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
	state := &legacyCryptoRuntimeState{
		keyHistory:     make(map[legacyCryptoKeyIdentity]legacyCryptoKeyRecord, 2),
		duration:       config.MaxRequestDuration,
		requests:       make(chan struct{}, config.MaxConcurrentRequests),
		memory:         semaphore.NewWeighted(config.MaxMemoryBytes),
		requestWeight:  request,
		responseWeight: response,
	}
	for _, key := range [...]*legacyCryptoKeyState{protocol.active, protocol.previous} {
		if key != nil {
			state.keyHistory[key.identity()] = legacyCryptoKeyRecord{
				used:    key.used,
				maximum: key.maxInvocations,
			}
		}
	}
	initial := config.Generation
	if initial == 0 {
		initial = 1
	}
	state.snapshot.Store(&legacyCryptoSnapshot{
		generation: initial,
		protocol:   protocol,
	})
	return state, nil
}

// freezeLegacyCryptoRoute 取得一个路由明确声明的兼容协议。
//
// 业务作用：确保一个 HTTP 路径的方法与媒体只对应一份历史或现代协议。
// 参数说明:
//   - route：同一目录中的原授权路由。
//
// 返回：无历史声明时返回 nil，无冲突时返回固定的运行时状态和响应方向；非法组合返回错误。
func freezeLegacyCryptoRoute(route AuthorizedRoute) (*legacyCryptoRoute, error) {
	if route.LegacyAES == nil && route.LegacyRSA == nil {
		return nil, nil
	}
	// 相同 JSON 媒体不提供协商依据，多个协议声明会让使用的密钥和正文不明确。
	if route.Crypto != nil || (route.LegacyAES != nil && route.LegacyRSA != nil) {
		return nil, ErrLegacyCryptoConfig
	}
	if aes := route.LegacyAES; aes != nil {
		if aes.Runtime == nil || aes.Runtime.state == nil {
			return nil, ErrLegacyCryptoConfig
		}
		declaration := &legacyCryptoRoute{
			state:           aes.Runtime.state,
			decryptRequest:  !aes.ResponseOnly,
			encryptResponse: aes.EncryptResponse || aes.ResponseOnly,
		}
		return declaration.withDisableHeader(aes.DisableHeader)
	}
	rsa := route.LegacyRSA
	if rsa.Runtime == nil || rsa.Runtime.state == nil {
		return nil, ErrLegacyCryptoConfig
	}
	declaration := &legacyCryptoRoute{
		state:           rsa.Runtime.state,
		decryptRequest:  !rsa.ResponseOnly,
		encryptResponse: rsa.EncryptResponse || rsa.ResponseOnly,
	}
	return declaration.withDisableHeader(rsa.DisableHeader)
}

// withDisableHeader 固定本路由原可信条件句柄。
//
// 业务作用：使应用发布的条件和授权路由一起冻结，禁止调用方重新赋值已发布条件。
// 参数说明:
//   - condition：可选的宿主显式可信条件。
//
// 返回：返回完整的路由声明，提供了空句柄时拒绝。
func (route *legacyCryptoRoute) withDisableHeader(condition *LegacyDisableHeaderCondition) (*legacyCryptoRoute, error) {
	if condition != nil {
		if condition.state == nil {
			return nil, ErrLegacyCryptoConfig
		}
		route.disable = condition.state
	}
	return route, nil
}

// prepare 将历史密码计划绑定到原 HTTP 业务入口。
//
// 业务作用：在确立路由前核对实际密钥资格、媒体合同和响应方法。
// 参数说明:
//   - route：已冻结的方法、请求媒体和业务模板。
//   - stats：只属于该路由的固定指标槽。
//   - next：按声明方向取得解码 JSON 或原明文请求的业务链。
//
// 返回：有效时返回等待授权调用的私有 handler，非法时不交付任何路由。
func (policy legacyCryptoRoute) prepare(route Route, stats *cryptoRouteMetrics, next http.Handler) (http.Handler, error) {
	if next == nil || (policy.encryptResponse && route.Method == http.MethodHead) {
		return nil, ErrLegacyCryptoConfig
	}
	if policy.decryptRequest && route.Consumes != "" {
		media, parameters, err := parseMediaDeclaration(route.Consumes)
		if err != nil || media != "application/json" || len(parameters) != 0 {
			return nil, ErrLegacyCryptoConfig
		}
	}
	state := policy.state
	active := state.snapshot.Load().protocol.active
	// 活动密钥在启动时必须有实际使用资格，历史只读密钥不能代替当前路由合同。
	if !active.availableAt(time.Now()) {
		return nil, ErrLegacyCryptoConfig
	}
	var handler http.Handler = http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if policy.disable != nil {
			// 已授权业务与受控短路都必须验证原入口证明，条件不能改变其它请求的加密方向。
			plain, err := policy.disable.evaluate(request)
			if err != nil {
				writeLegacyCryptoProblem(writer, http.StatusServiceUnavailable)
				state.observe(request.Context(), cryptoInvalidEvent, false)
				return
			}
			if plain != nil {
				if short := authCryptoResponse(plain); short != nil {
					// 本次可信条件已经明确关闭两个密码方向，仍直接结束身份响应，不能运行原业务。
					if !legacyCryptoCanProceed(plain.Context()) {
						writeLegacyCryptoProblem(writer, http.StatusServiceUnavailable)
						return
					}
					short.ServeHTTP(writer, plain)
					return
				}
				stats.serveLegacyHandler(writer, plain, next)
				return
			}
		}
		policy.serve(writer, request, stats, next)
	})
	if !policy.decryptRequest && route.Consumes != "" {
		// 明文请求媒体失败应保持原 HTTP 合同，在开始隔离业务响应前拒绝。
		consumes, err := TryConsumesMiddleware(route.Consumes)
		if err != nil {
			return nil, err
		}
		handler = consumes(handler)
	}
	return handler, nil
}

// serve 在已授权业务或受控身份短路上执行声明的历史密码方向。
//
// 业务作用：按声明方向持有实际资源到处理退出，解密路由只交付完整 JSON，独立加密响应保留原明文请求。
// 参数说明:
//   - writer：当前网络响应出口。
//   - request：已授权业务请求，或携带本路由私有受控响应的原网络请求。
//   - stats：本路由的实际处理结果及耗时槽。
//   - next：原媒体检查及业务链。
//
// 返回：成功时交付原业务或受控响应，拒绝或封装失败时只发送固定公开错误。
func (policy legacyCryptoRoute) serve(writer http.ResponseWriter, request *http.Request, stats *cryptoRouteMetrics, next http.Handler) {
	state := policy.state
	// 同一请求只读取一次当前协议，轮换后的候选不能替换已经开始处理的响应密钥。
	protocol := &state.snapshot.Load().protocol
	start := time.Now()
	ctx, cancel := context.WithTimeout(request.Context(), state.duration)
	defer cancel()
	outcome := cryptoMetricFailure
	if policy.decryptRequest {
		defer func() {
			if outcome != cryptoMetricSuccess {
				if outcome == cryptoMetricFailure && legacyCryptoDeadlineExceeded(ctx) {
					outcome = cryptoMetricTimeout
				}
				stats.recordDirection(ctx, cryptoMetricDecrypt, outcome, start)
			}
		}()
		if status := legacyCryptoHeaderStatus(request.Header); status != 0 {
			outcome = cryptoMetricRejected
			writeLegacyCryptoProblem(writer, status)
			state.observe(ctx, cryptoInvalidEvent, false)
			return
		}
	} else if _, present, err := metadataHeader(request.Header, "Idempotency-Key", 1, 190); present || err != nil {
		// 独立加密响应同样不能由另一请求重放原密文。
		writeLegacyCryptoProblem(writer, http.StatusBadRequest)
		state.observe(ctx, cryptoInvalidEvent, false)
		return
	}
	select {
	case state.requests <- struct{}{}:
		defer func() {
			<-state.requests
		}()
	default:
		writeLegacyCryptoProblem(writer, http.StatusServiceUnavailable)
		state.observe(ctx, cryptoCapacityEvent, false)
		return
	}
	var weight int64
	if policy.decryptRequest {
		weight += state.requestWeight
	}
	if policy.encryptResponse {
		weight += state.responseWeight
	}
	// 读取前保留实际所需空间，调用取消后仍由原调用清理并释放资源。
	if !legacyCryptoCanProceed(ctx) {
		writeLegacyCryptoProblem(writer, http.StatusServiceUnavailable)
		return
	}
	if !state.memory.TryAcquire(weight) {
		writeLegacyCryptoProblem(writer, http.StatusServiceUnavailable)
		state.observe(ctx, cryptoCapacityEvent, false)
		return
	}
	defer state.memory.Release(weight)
	state.observe(ctx, cryptoCapacityEvent, true)
	// 同步恢复诊断可能跨过原期限，仍应保留已取得的容量直到原调用清理后退出。
	if !legacyCryptoCanProceed(ctx) {
		writeLegacyCryptoProblem(writer, http.StatusServiceUnavailable)
		return
	}
	if !policy.decryptRequest {
		active := protocol.active
		// 没有解密结果时只固定当前密钥；历史密钥不能为独立响应签发新密文。
		if !active.availableAt(time.Now()) {
			writeLegacyCryptoProblem(writer, http.StatusServiceUnavailable)
			state.observe(ctx, cryptoKeyEvent, false)
			return
		}
		exchange := &LegacyCryptoExchange{
			key:    active,
			limits: protocol.limits,
		}
		if short := authCryptoResponse(request); short != nil {
			next = short
		}
		state.writeLegacyCryptoResponse(writer, request.WithContext(ctx), exchange, stats, next)
		return
	}
	raw, status := readCryptoEnvelope(ctx, writer, request, protocol.limits.MaxRequestEnvelopeBytes)
	if status != 0 {
		if status < http.StatusInternalServerError {
			outcome = cryptoMetricRejected
		}
		writeLegacyCryptoProblem(writer, status)
		if outcome == cryptoMetricRejected {
			state.observe(ctx, cryptoInvalidEvent, false)
		}
		return
	}
	defer clear(raw)
	plaintext, exchange, err := protocol.OpenRequest(raw, time.Now())
	if err != nil {
		switch {
		case errors.Is(err, ErrLegacyCryptoLimit):
			status = http.StatusRequestEntityTooLarge
			outcome = cryptoMetricRejected
		case errors.Is(err, ErrLegacyCryptoKey):
			status = http.StatusServiceUnavailable
		default:
			status = http.StatusBadRequest
			outcome = cryptoMetricRejected
		}
		writeLegacyCryptoProblem(writer, status)
		if outcome == cryptoMetricRejected {
			state.observe(ctx, cryptoInvalidEvent, false)
		} else {
			state.observe(ctx, cryptoKeyEvent, false)
		}
		return
	}
	defer clear(plaintext)
	state.observe(ctx, cryptoKeyEvent, true)
	// 本次原密钥的真实成功只恢复诊断，重新确认期限后才可交付明文。
	if !legacyCryptoCanProceed(ctx) {
		writeLegacyCryptoProblem(writer, http.StatusServiceUnavailable)
		return
	}
	var business *http.Request
	if short := authCryptoResponse(request); short != nil {
		// 同请求密钥已经选定，短路只需用其封装响应，销毁不再交给业务的请求明文。
		clear(plaintext)
		business = request.WithContext(ctx)
		next = short
	} else {
		business = cryptoJSONRequest(request, ctx, plaintext)
	}
	outcome = cryptoMetricSuccess
	stats.recordDirection(ctx, cryptoMetricDecrypt, outcome, start)
	if policy.encryptResponse {
		state.writeLegacyCryptoResponse(writer, business, exchange, stats, next)
		return
	}
	stats.serveLegacyHandler(writer, business, next)
}

// serveLegacyHandler 记录只解密或经可信入口授权的明文业务。
//
// 业务作用：只在实际调用业务时统计业务耗时，明文路径不产生密码阶段计数。
// 参数说明:
//   - writer：原 HTTP 响应出口。
//   - request：业务有权访问的原受限请求。
//   - next：实际业务链。
//
// 返回：按原状态发送业务响应，并记录本次调用耗时。
func (stats *cryptoRouteMetrics) serveLegacyHandler(writer http.ResponseWriter, request *http.Request, next http.Handler) {
	start := time.Now()
	defer func() {
		stats.durations[cryptoMetricHandler].observe(time.Since(start))
	}()
	next.ServeHTTP(writer, request)
}

// legacyCryptoCanProceed 复验当前处理仍有原期限内的执行资格。
//
// 业务作用：日志或密码操作完成后实际越过期限的调用不能进入业务或发布结果。
// 参数说明:
//   - ctx：本次网络请求固定的原处理上下文。
//
// 返回：未取消且仍在期限内时为真；明确超时同时记入总结果。
func legacyCryptoCanProceed(ctx context.Context) bool {
	if legacyCryptoDeadlineExceeded(ctx) {
		markCryptoMetricTimeout(ctx)
		return false
	}
	return ctx.Err() == nil
}

// legacyCryptoDeadlineExceeded 核对密码阶段是否实际越过原期限。
//
// 业务作用：真实连接可以先于上下文定时器报告期限届满，两个信号代表同一次超时。
// 参数说明:
//   - ctx：从本次网络请求派生的原截止上下文。
//
// 返回：明确到期时为真，提前取消或仍在期限内时为假。
func legacyCryptoDeadlineExceeded(ctx context.Context) bool {
	if err := ctx.Err(); err != nil {
		return errors.Is(err, context.DeadlineExceeded)
	}
	deadline, exists := ctx.Deadline()
	return exists && !time.Now().Before(deadline)
}

// legacyCryptoHeaderStatus 验证旧 AES 信封所需的唯一媒体及传输声明。
//
// 业务作用：按历史 JSON 媒体兼容 charset，同时阻止编码叠加和独立 HTTP 幂等声明。
// 参数说明:
//   - headers：原 HTTP 请求头。
//
// 返回：格式有效时返回零，否则返回公开拒绝状态。
func legacyCryptoHeaderStatus(headers http.Header) int {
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

// writeLegacyCryptoResponse 隔离并封装需要历史密码响应的业务结果。
//
// 业务作用：完整业务或受控身份结果的 data 封装成功后才发布固定头和状态。
// 参数说明:
//   - writer：当前网络响应出口。
//   - request：已获准且仍受原期限约束的业务请求。
//   - exchange：持有打开原请求的同一密钥，或独立响应所固定的当前密钥。
//   - stats：只属于当前路由的业务与加密指标槽。
//   - next：生成 BaseResponse 的原业务链或受控身份响应。
//
// 返回：成功发布完整信封；业务异常、超时或封装失败时只发布固定故障。
func (state *legacyCryptoRuntimeState) writeLegacyCryptoResponse(writer http.ResponseWriter, request *http.Request, exchange *LegacyAESExchange, stats *cryptoRouteMetrics, next http.Handler) {
	capture := &cryptoResponseCapture{
		header: make(http.Header),
		limit:  exchange.limits.MaxResponsePlaintextBytes,
	}
	defer func() {
		clear(capture.body)
	}()
	// 业务写入私有缓冲，原 key 失效或业务失败时不会发布已写入的部分明文。
	handlerStart := time.Now()
	completed := runCryptoHandler(capture, request, next)
	stats.durations[cryptoMetricHandler].observe(time.Since(handlerStart))
	start := time.Now()
	ctx := request.Context()
	outcome := cryptoMetricFailure
	defer func() {
		if outcome == cryptoMetricFailure && legacyCryptoDeadlineExceeded(ctx) {
			outcome = cryptoMetricTimeout
		}
		stats.recordDirection(ctx, cryptoMetricEncrypt, outcome, start)
		// 成功由实际网络写入确定，日志不能恢复已被拒绝或过期的响应。
		state.observe(ctx, cryptoResponseEvent, outcome == cryptoMetricSuccess)
	}()
	if !completed || capture.failed || !legacyCryptoCanProceed(ctx) {
		writeLegacyCryptoProblem(writer, http.StatusServiceUnavailable)
		return
	}
	body, err := exchange.SealResponse(capture.body, time.Now())
	if err != nil || !legacyCryptoCanProceed(ctx) {
		writeLegacyCryptoProblem(writer, http.StatusServiceUnavailable)
		return
	}
	// 先完成受限信封，再发布允许的业务头与状态，只有网络出口完整接收才计成功。
	copyCryptoResponseHeaders(writer.Header(), capture.frozen)
	if writeCryptoWire(writer, capture.status, LegacyCryptoMediaType, body) {
		outcome = cryptoMetricSuccess
	}
}

// writeLegacyCryptoProblem 发送历史 AES 路由的公开失败结果。
//
// 业务作用：使用固定业务响应骨架交付安全失败，保护原业务和密码诊断。
// 参数说明:
//   - writer：当前网络响应出口。
//   - status：由当前路由验证阶段确定的 HTTP 状态。
//
// 返回：发送无业务正文的 JSON，避免缓存及二次变换。
func writeLegacyCryptoProblem(writer http.ResponseWriter, status int) {
	body := []byte(`{"code":` + strconv.Itoa(status) + `,"msg":"安全请求处理失败"}`)
	writeCryptoWire(writer, status, LegacyCryptoMediaType, body)
}
