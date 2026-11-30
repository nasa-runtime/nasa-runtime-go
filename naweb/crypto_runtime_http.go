package naweb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	modernCryptoInvalid     = "invalid_secure_request"
	modernCryptoSize        = "secure_request_too_large"
	modernCryptoExpired     = "secure_request_expired"
	modernCryptoReplayed    = "secure_request_replayed"
	modernCryptoUnavailable = "secure_service_unavailable"
)

// serveRoute 业务作用：为已授权业务或本路由明确允许的身份短路执行认证解密、时间窗、重放与响应封装。
// 参数说明：
// - writer：本次真实 HTTP 响应出口。
// - request：原已通过授权的实际 HTTP 请求，或携带私有短路结果的同一网络请求。
// - policy：启动时冻结的静态路由声明。
// - stats：同一静态路由的原计数槽。
// - next：现有媒体检查及业务入口。
// 返回：占位明确后调用业务或处理受控响应。拒绝及短路均不进入业务，响应封装失败只交付固定诊断。
func (state *modernCryptoRuntimeState) serveRoute(writer http.ResponseWriter, request *http.Request, policy ModernCryptoRoute, stats *cryptoRouteMetrics, next http.Handler) {
	config := state.config
	now := time.Now()
	ctx, cancel := context.WithTimeout(request.Context(), config.MaxRequestDuration)
	defer cancel()
	outcome := cryptoMetricFailure
	exitedDecrypt := false
	defer func() {
		if !exitedDecrypt {
			if outcome == cryptoMetricFailure && errors.Is(ctx.Err(), context.DeadlineExceeded) {
				outcome = cryptoMetricTimeout
			}
			stats.recordDirection(ctx, cryptoMetricDecrypt, outcome, now)
		}
	}()
	tenant := policy.FixedTenant
	if tenant == "" {
		security, accepted := SecurityFromContext(request.Context())
		if accepted {
			tenant, _ = security.Principal().Tenant()
		}
	}
	route := ModernCryptoRouteContext{
		TenantScope: tenant,
		KeyScope:    policy.KeyScope,
		Audience:    policy.Audience,
		Method:      request.Method,
		Target:      request.RequestURI,
	}
	if !route.valid() {
		outcome = cryptoMetricRejected
		writeModernCryptoProblem(writer, http.StatusBadRequest, modernCryptoInvalid)
		state.observe(ctx, cryptoInvalidEvent, false)
		return
	}
	if status := modernCryptoHeaderStatus(request.Header); status != 0 {
		outcome = cryptoMetricRejected
		writeModernCryptoProblem(writer, status, modernCryptoInvalid)
		state.observe(ctx, cryptoInvalidEvent, false)
		return
	}
	select {
	case state.requests <- struct{}{}:
		defer func() {
			<-state.requests
		}()
	default:
		writeModernCryptoProblem(writer, http.StatusServiceUnavailable, modernCryptoUnavailable)
		state.observe(ctx, cryptoCapacityEvent, false)
		return
	}
	weight := state.requestWeight
	if policy.EncryptResponse {
		weight = state.duplexWeight
	}
	// 读取前锁定容量，取消只能阻止后续交付，只有原处理及清理真实退出后才归还额度。
	if ctx.Err() != nil || !state.memory.TryAcquire(weight) {
		writeModernCryptoProblem(writer, http.StatusServiceUnavailable, modernCryptoUnavailable)
		state.observe(ctx, cryptoCapacityEvent, false)
		return
	}
	defer state.memory.Release(weight)
	state.observe(ctx, cryptoCapacityEvent, true)
	if ctx.Err() != nil {
		writeModernCryptoProblem(writer, http.StatusServiceUnavailable, modernCryptoUnavailable)
		return
	}
	envelope, status := readModernCryptoRequest(ctx, writer, request, config.RequestWire)
	if status != 0 {
		writeModernCryptoRequestProblem(writer, status)
		if status != http.StatusServiceUnavailable {
			outcome = cryptoMetricRejected
			state.observe(ctx, cryptoInvalidEvent, false)
		}
		return
	}
	if len(envelope.Ciphertext)-modernCryptoTagBytes > config.MaxRequestPlaintextBytes {
		outcome = cryptoMetricRejected
		writeModernCryptoProblem(writer, http.StatusRequestEntityTooLarge, modernCryptoSize)
		state.observe(ctx, cryptoInvalidEvent, false)
		return
	}
	if ctx.Err() != nil {
		writeModernCryptoProblem(writer, http.StatusServiceUnavailable, modernCryptoUnavailable)
		return
	}
	plaintext, proof, err := config.Keys.OpenRequest(envelope, route, now)
	if err != nil {
		outcome = cryptoMetricRejected
		writeModernCryptoProblem(writer, http.StatusBadRequest, modernCryptoInvalid)
		state.observe(ctx, cryptoInvalidEvent, false)
		return
	}
	defer clear(plaintext)
	// 时间窗和原子占位必须晚于 AEAD 验证，未认证请求无权消耗业务请求标识。
	if envelope.TimestampMillis < now.Add(-config.ClockPastWindow).UnixMilli() || envelope.TimestampMillis > now.Add(config.ClockFutureSkew).UnixMilli() {
		outcome = cryptoMetricRejected
		writeModernCryptoProblem(writer, http.StatusConflict, modernCryptoExpired)
		state.observe(ctx, cryptoInvalidEvent, false)
		return
	}
	outcome = state.claimModernCryptoRequest(ctx, writer, route, envelope, stats)
	if outcome != cryptoMetricSuccess {
		return
	}
	if status := modernCryptoJSONStatus(plaintext, config.MaxJSONDepth); status != 0 {
		outcome = cryptoMetricRejected
		writeModernCryptoRequestProblem(writer, status)
		state.observe(ctx, cryptoInvalidEvent, false)
		return
	}
	if ctx.Err() != nil {
		outcome = cryptoMetricFailure
		writeModernCryptoProblem(writer, http.StatusServiceUnavailable, modernCryptoUnavailable)
		return
	}
	var business *http.Request
	if short, ok := request.Context().Value(authCryptoShortCircuitKey{}).(AuthOutcome); ok {
		// 短路仍须通过同请求密码和重放门禁，已经证明的请求明文不交给任何处理者。
		clear(plaintext)
		business = request.WithContext(ctx)
		next = http.HandlerFunc(short.writeShortCircuit)
	} else {
		business = cryptoJSONRequest(request, ctx, plaintext)
	}
	stats.recordDirection(ctx, cryptoMetricDecrypt, cryptoMetricSuccess, now)
	exitedDecrypt = true
	if policy.EncryptResponse {
		state.writeModernCryptoResponse(writer, business, proof, stats, next)
		return
	}
	start := time.Now()
	defer func() {
		stats.durations[cryptoMetricHandler].observe(time.Since(start))
	}()
	next.ServeHTTP(writer, business)
}

// cryptoJSONRequest 为业务层构造已经解码的完整请求。
//
// 业务作用：把外层信封的传输元数据和原密文与业务正文隔离。
// 参数说明:
//   - request：原 HTTP 请求及其身份上下文。
//   - ctx：约束本次业务处理的上下文。
//   - plaintext：已满足当前协议的完整业务 JSON。
//
// 返回：返回业务专用请求，原请求及其报头保持原值。
func cryptoJSONRequest(request *http.Request, ctx context.Context, plaintext []byte) *http.Request {
	business := request.Clone(ctx)
	business.Body = io.NopCloser(bytes.NewReader(plaintext))
	business.ContentLength = int64(len(plaintext))
	business.GetBody = nil
	business.TransferEncoding = nil
	business.Trailer = nil
	business.Header.Del("Content-Length")
	business.Header.Del("Content-Encoding")
	business.Header.Set("Content-Type", "application/json")
	return business
}

// modernCryptoHeaderStatus 业务作用：识别唯一密码信封媒体并禁止编码叠加或与 HTTP 幂等同时使用。
// 参数说明：
// - headers：原请求头。
// 返回：原协议头合法时为零，冲突幂等为 400，媒体和编码异常为 415。
func modernCryptoHeaderStatus(headers http.Header) int {
	values, present, err := metadataHeader(headers, "Content-Type", 1, 4096)
	if err != nil || !present || len(values) != 1 || values[0] != ModernCryptoMediaType {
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

// readModernCryptoRequest 业务作用：读取单条有界信封，并为支持的真实 HTTP 连接限制物理读取截止时刻。
// 参数说明：
// - ctx：当前请求真正的截止上下文。
// - writer：用于设置连接读取期限的原出口。
// - request：拥有尚未读取的原始 HTTP 正文。
// - limits：本方向的外层、密文及字段限额。
// 返回：完整信封或公开错误状态；不会向业务交付部分请求。
func readModernCryptoRequest(ctx context.Context, writer http.ResponseWriter, request *http.Request, limits ModernCryptoWireLimits) (ModernCryptoEnvelope, int) {
	var empty ModernCryptoEnvelope
	body, status := readCryptoEnvelope(ctx, writer, request, limits.MaxEnvelopeBytes)
	if status != 0 {
		return empty, status
	}
	defer clear(body)
	envelope, err := ParseModernCryptoEnvelope(body, limits)
	if errors.Is(err, ErrModernCryptoWireLimit) {
		return empty, http.StatusRequestEntityTooLarge
	}
	if err != nil {
		return empty, http.StatusBadRequest
	}
	return envelope, 0
}

// readCryptoEnvelope 读取原 HTTP 请求中有限的完整信封。
//
// 业务作用：在最早可见的传输层限制正文大小和真实读取期限。
// 参数说明:
//   - ctx：本次处理的原截止上下文。
//   - writer：可用于设置物理连接读取期限的原响应出口。
//   - request：拥有未读正文的 HTTP 请求。
//   - maximum：当前协议的信封字节上限。
//
// 返回：成功返回完整有界正文；超时、读取失败或超限时只返回公开状态，不传递部分正文。
func readCryptoEnvelope(ctx context.Context, writer http.ResponseWriter, request *http.Request, maximum int) ([]byte, int) {
	if request.ContentLength > int64(maximum) {
		return nil, http.StatusRequestEntityTooLarge
	}
	if request.Body == nil {
		return nil, http.StatusBadRequest
	}
	controller := http.NewResponseController(writer)
	deadline, hasDeadline := ctx.Deadline()
	if hasDeadline {
		if err := controller.SetReadDeadline(deadline); err != nil && !errors.Is(err, http.ErrNotSupported) {
			return nil, http.StatusServiceUnavailable
		}
	}
	defer request.Body.Close()
	body, err := io.ReadAll(io.LimitReader(request.Body, int64(maximum)+1))
	if ctx.Err() != nil || (hasDeadline && !time.Now().Before(deadline)) {
		clear(body)
		return nil, http.StatusServiceUnavailable
	}
	if err != nil {
		clear(body)
		return nil, http.StatusBadRequest
	}
	if len(body) > maximum {
		clear(body)
		return nil, http.StatusRequestEntityTooLarge
	}
	return body, 0
}

// claimModernCryptoRequest 业务作用：仅将已经认证并通过时间窗的请求标识提交给原重放来源。
// 参数说明：
// - ctx：覆盖本次处理的原总期限。
// - writer：本次请求的响应出口，仅用于固定拒绝。
// - route：本次确立的受信租户及密钥域。
// - envelope：已经认证的原明密文信封身份。
// - stats：本路由实际占位结果的累积槽。
// 返回：只有首次可靠占位及仍有效的总期限允许继续，未知时保留原占位并阻止业务。
func (state *modernCryptoRuntimeState) claimModernCryptoRequest(ctx context.Context, writer http.ResponseWriter, route ModernCryptoRouteContext, envelope ModernCryptoEnvelope, stats *cryptoRouteMetrics) cryptoMetricOutcome {
	config := state.config
	claim, cancel := context.WithTimeout(ctx, config.ReplayTimeout)
	defer cancel()
	if claim.Err() != nil {
		writeModernCryptoProblem(writer, http.StatusServiceUnavailable, modernCryptoUnavailable)
		return cryptoMetricFailure
	}
	fresh, err := config.Replay.Reserve(claim, ModernCryptoReplayKey{
		TenantScope: route.TenantScope,
		KeyScope:    route.KeyScope,
		KeyID:       envelope.KeyID,
		RequestID:   envelope.RequestID,
	}, config.ReplayTTL)
	if err != nil || claim.Err() != nil {
		incrementAuthorization(&stats.replay[cryptoMetricBackendFailure])
		writeModernCryptoProblem(writer, http.StatusServiceUnavailable, modernCryptoUnavailable)
		state.observe(ctx, cryptoReplayEvent, false)
		if errors.Is(claim.Err(), context.DeadlineExceeded) {
			return cryptoMetricTimeout
		}
		return cryptoMetricFailure
	}
	if fresh {
		incrementAuthorization(&stats.replay[cryptoMetricFresh])
	} else {
		incrementAuthorization(&stats.replay[cryptoMetricDuplicate])
	}
	state.observe(ctx, cryptoReplayEvent, true)
	// 同步恢复日志可能跨过总期限或原后端期限；保留原占位并阻止迟到业务进入。
	if claim.Err() != nil {
		writeModernCryptoProblem(writer, http.StatusServiceUnavailable, modernCryptoUnavailable)
		if errors.Is(claim.Err(), context.DeadlineExceeded) {
			return cryptoMetricTimeout
		}
		return cryptoMetricFailure
	}
	if !fresh {
		writeModernCryptoProblem(writer, http.StatusConflict, modernCryptoReplayed)
		return cryptoMetricRejected
	}
	return cryptoMetricSuccess
}

// modernCryptoJSONStatus 业务作用：校验认证明文是一条有界深度的 JSON，不创建可放大的对象树。
// 参数说明：
// - body：请求解密后的原字节或加密前完整响应。
// - maximum：允许的最大容器深度。
// 返回：为零时 JSON 合法，否则返回语法错误或深度超限对应的 HTTP 状态。
func modernCryptoJSONStatus(body []byte, maximum int) int {
	if !utf8.Valid(body) || !json.Valid(body) {
		return http.StatusBadRequest
	}
	depth, inString, escaped := 0, false, false
	for _, char := range body {
		if inString {
			switch {
			case escaped:
				escaped = false
			case char == '\\':
				escaped = true
			case char == '"':
				inString = false
			}
			continue
		}
		switch char {
		case '"':
			inString = true
		case '{', '[':
			depth++
			if depth > maximum {
				return http.StatusRequestEntityTooLarge
			}
		case '}', ']':
			depth--
		}
	}
	return 0
}

// writeModernCryptoRequestProblem 业务作用：收敛信封读取和业务 JSON 的失败分类。
// 参数说明：
// - writer：原 HTTP 响应出口。
// - status：已判定的请求失败状态。
// 返回：发送固定错误正文，不带原请求信息。
func writeModernCryptoRequestProblem(writer http.ResponseWriter, status int) {
	switch status {
	case http.StatusRequestEntityTooLarge:
		writeModernCryptoProblem(writer, status, modernCryptoSize)
	case http.StatusServiceUnavailable:
		writeModernCryptoProblem(writer, status, modernCryptoUnavailable)
	default:
		writeModernCryptoProblem(writer, http.StatusBadRequest, modernCryptoInvalid)
	}
}

// writeModernCryptoProblem 业务作用：发送公开密码错误并禁止缓存或压缩业务处理细节。
// 参数说明：
// - writer：原 HTTP 响应出口。
// - status：当前处理确定的原 HTTP 状态。
// - code：内部固定的低基数协议错误码。
// 返回：固定错误响应，不包含业务明文、密钥、后端异常或信封内容。
func writeModernCryptoProblem(writer http.ResponseWriter, status int, code string) {
	body := []byte(`{"code":` + strconv.Quote(code) + `,"msg":"安全请求处理失败"}`)
	writeCryptoWire(writer, status, "application/json", body)
}
