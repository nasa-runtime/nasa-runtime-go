package naweb

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
)

var errModernCryptoResponse = errors.New("naweb: invalid encrypted response")

type modernCryptoResponse struct {
	header http.Header
	frozen http.Header
	body   []byte
	limit  int
	status int
	failed bool
}

// writeModernCryptoResponse 业务作用：在受控缓冲中运行原业务并只将加密后的完整响应发布到连接。
// 参数说明：
// - writer：实际网络出口。
// - request：已通过身份、认证解密及重放的请求。
// - proof：本次请求的原密钥及关联凭据。
// - stats：同一静态路由的业务及加密阶段计数。
// - next：处理解密后的原业务链。
// 返回：交付同请求信封或固定故障。业务阻塞时保留密码与明文资源责任，直到实际返回。
func (state *modernCryptoRuntimeState) writeModernCryptoResponse(writer http.ResponseWriter, request *http.Request, proof *ModernCryptoAuthenticatedRequest, stats *cryptoRouteMetrics, next http.Handler) {
	limits := state.config
	outcome := cryptoMetricFailure
	start := time.Now()
	defer func() {
		state.observe(request.Context(), modernCryptoResponseEvent, outcome == cryptoMetricSuccess)
		stats.recordDirection(request.Context(), cryptoMetricEncrypt, outcome, start)
	}()
	capture := &modernCryptoResponse{
		header: make(http.Header),
		limit:  limits.MaxResponsePlaintextBytes,
	}
	defer func() {
		clear(capture.body)
	}()
	// 捕获器不提供 Flush、Hijack 和 Unwrap，业务的部分响应不能越过密码完成门禁。
	completed := runModernCryptoHandler(capture, request, next)
	stats.durations[cryptoMetricHandler].observe(time.Since(start))
	start = time.Now()
	if capture.status == 0 {
		capture.WriteHeader(http.StatusOK)
	}
	status, payload := capture.status, capture.body
	useBusinessHeaders := true
	if !completed || capture.failed || request.Context().Err() != nil || modernCryptoJSONStatus(payload, limits.MaxJSONDepth) != 0 {
		if errors.Is(request.Context().Err(), context.DeadlineExceeded) {
			outcome = cryptoMetricTimeout
		}
		status = http.StatusServiceUnavailable
		payload = []byte(`{"code":503,"msg":"安全服务暂不可用","data":null}`)
		useBusinessHeaders = false
	}
	if len(payload) > limits.MaxResponsePlaintextBytes {
		writeModernCryptoProblem(writer, http.StatusServiceUnavailable, modernCryptoUnavailable)
		return
	}
	sealed, err := limits.Keys.SealResponse(proof, uint16(status), payload, time.Now())
	if err != nil {
		writeModernCryptoProblem(writer, http.StatusServiceUnavailable, modernCryptoUnavailable)
		return
	}
	body, err := EncodeModernCryptoEnvelope(sealed, limits.ResponseWire)
	if err != nil {
		writeModernCryptoProblem(writer, http.StatusServiceUnavailable, modernCryptoUnavailable)
		return
	}
	// 封装本身也可能跨过原期限，已生成的业务密文失去发布资格，连接只能收到固定失败。
	if useBusinessHeaders && request.Context().Err() != nil {
		if errors.Is(request.Context().Err(), context.DeadlineExceeded) {
			outcome = cryptoMetricTimeout
		}
		writeModernCryptoProblem(writer, http.StatusServiceUnavailable, modernCryptoUnavailable)
		return
	}
	// 先取得完整认证密文，再复制允许的业务头并发布实际绑定状态，不能透传旧实体摘要或长度。
	if useBusinessHeaders {
		copyModernCryptoResponseHeaders(writer.Header(), capture.frozen)
	}
	written := writeModernCryptoWire(writer, status, ModernCryptoMediaType, body)
	if useBusinessHeaders && written {
		outcome = cryptoMetricSuccess
	}
}

// runModernCryptoHandler 业务作用：执行原业务并把 panic 收敛成上层可安全封装的固定故障。
// 参数说明：
// - writer：拥有请求专用的私有响应缓冲区。
// - request：业务取得的已解密 HTTP 请求。
// - next：同步原业务链，不产生独立 goroutine。
// 返回：正常返回时为 true；panic 时为 false，Goexit 沿调用栈排干，不发布部分响应。
func runModernCryptoHandler(writer http.ResponseWriter, request *http.Request, next http.Handler) (completed bool) {
	defer func() {
		if !completed {
			_ = recover()
		}
	}()
	next.ServeHTTP(writer, request)
	return true
}

// Header 业务作用：让原业务写入待认证发布的独立 HTTP 头集合。
// 参数说明: 无。
// 返回：原请求的私有头部；修改不会直接触及连接。
func (capture *modernCryptoResponse) Header() http.Header {
	return capture.header
}

// WriteHeader 业务作用：冻结第一个最终 HTTP 状态及有界头部供认证使用。
// 参数说明：
// - status：原业务决定的 HTTP 状态。
// 返回：冻结最终状态；无正文、切换协议或超范围响应被记为不可加密。
func (capture *modernCryptoResponse) WriteHeader(status int) {
	if capture.status != 0 || capture.failed {
		return
	}
	if !modernCryptoResponseStatusAllowed(status) {
		capture.failed = true
		return
	}
	if len(capture.header) > 64 {
		capture.failed = true
		return
	}
	remaining := 16 << 10
	for key, values := range capture.header {
		remaining -= len(key)
		for _, value := range values {
			remaining -= len(value) + 1
			if remaining < 0 {
				capture.failed = true
				return
			}
		}
	}
	if remaining < 0 {
		capture.failed = true
		return
	}
	capture.status = status
	capture.frozen = capture.header.Clone()
}

// modernCryptoResponseStatusAllowed 业务作用：由实际密码响应和同目录文档共享可承载完整 JSON 的状态范围。
// 参数说明：
// - status：待使用的 HTTP 状态。
// 返回：最终响应且协议允许正文时为 true。
func modernCryptoResponseStatusAllowed(status int) bool {
	return status >= 200 && status <= 599 && status != http.StatusNoContent && status != http.StatusResetContent && status != http.StatusNotModified
}

// Write 业务作用：在上限内保留全部业务响应供一次 AEAD 操作。
// 参数说明：
// - body：业务本次写入的正文片段。
// 返回：完整追加时返回字节数；状态或正文超限整条响应失败，不向连接写入。
func (capture *modernCryptoResponse) Write(body []byte) (int, error) {
	if capture.status == 0 {
		capture.WriteHeader(http.StatusOK)
	}
	if capture.failed || len(body) > capture.limit-len(capture.body) {
		capture.failed = true
		return 0, errModernCryptoResponse
	}
	capture.body = append(capture.body, body...)
	return len(body), nil
}

// copyModernCryptoResponseHeaders 业务作用：仅转发可用于新密文实体的已冻结响应头。
// 参数说明：
// - destination：实际响应出口的头部。
// - source：业务首次提交最终状态时的快照。
// 返回：保留业务元数据，原明文实体的校验头及逐跳控制不会附到新密文。
func copyModernCryptoResponseHeaders(destination, source http.Header) {
	for key, values := range source {
		name := strings.ToLower(key)
		switch name {
		case "cache-control", "content-type", "content-encoding", "content-length", "content-range", "content-md5", "digest", "content-digest", "etag", "transfer-encoding", "trailer", "connection", "upgrade", "keep-alive", "proxy-authenticate", "proxy-authorization":
			continue
		}
		if strings.HasPrefix(name, strings.ToLower(http.TrailerPrefix)) {
			continue
		}
		for _, value := range values {
			if !strings.ContainsAny(value, "\r\n\x00") {
				destination.Add(key, value)
			}
		}
	}
}

// writeModernCryptoWire 业务作用：发送已经冻结的密文或固定协议错误，禁止缓存和压缩转换。
// 参数说明：
// - writer：实际响应出口。
// - status：与密文 AAD 对应或已映射的 HTTP 状态。
// - contentType：固定协议媒体类型。
// - body：完整密文信封或无敏感正文的固定错误。
// 返回：完整写入时为 true；连接失败时不重试或尝试发送原明文。
func writeModernCryptoWire(writer http.ResponseWriter, status int, contentType string, body []byte) bool {
	headers := writer.Header()
	for _, field := range [...]string{"Etag", "Content-Md5", "Digest", "Content-Digest", "Content-Range", "Transfer-Encoding", "Trailer"} {
		headers.Del(field)
	}
	headers.Set("Content-Type", contentType)
	headers.Set("Content-Length", strconv.Itoa(len(body)))
	headers.Set("Content-Encoding", "identity")
	headers.Set("Cache-Control", "no-store, no-transform")
	writer.WriteHeader(status)
	written, err := writer.Write(body)
	return err == nil && written == len(body)
}
