package httpclient

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/textproto"
	"strings"

	"nasa/natelemetry"
)

// Do 业务作用：在同一次总预算与真实并发额度内选址并执行一次HTTP传输，保留完整响应和全部读取、关闭及日志责任。
// 参数说明：
// - ctx：调用方的存活上下文；无期限时仍受冻结客户端总超时约束。
// - request：由NewRequest冻结的普通、强制外部或显式服务意图，允许并发复用但不能从描述反向重建权限。
// 返回：完整读取的响应；非2xx同时带ErrStatus，关闭失败仍保留已收到的完整事实并带ErrBodyClose。其它失败可能已发出请求，无自动重试或重定向。底层传输内部行为归宿主传输合同；取消不等于Body、传输或日志已经退出。
func (c *Client) Do(ctx context.Context, request *Request) (*Response, error) {
	return c.execute(ctx, callPlan{request: request})
}

// ExternalAdmission 让宿主在固定外部请求移交传输前，同步复验本地发布资格。
type ExternalAdmission func(ctx context.Context, submit func() error) error

// DoExternalAdmitted 业务作用：在完成外部请求准备后，按宿主的短同步门禁向有限传输任务移交一次实际请求。
// 参数说明：
// - ctx：本次请求的原总预算。
// - request：明确声明 External 的冻结请求。
// - admit：只在实际资格保护区内调用一次 submit，不等待网络且不保留回调。
// 返回：全部传输、正文及日志实际退出后的结果。拒绝且未提交时返回 ErrAdmission，已移交后的异常保留可能发送的语义。
func (c *Client) DoExternalAdmitted(ctx context.Context, request *Request, admit ExternalAdmission) (*Response, error) {
	if request == nil || request.state == nil || request.state.kind != TargetExternal || admit == nil {
		return nil, ErrRequest
	}
	return c.execute(ctx, callPlan{
		request:  request,
		external: admit,
	})
}

type callPlan struct {
	request     *Request
	prepare     func(context.Context, int) (*Request, error)
	status      StatusHandler
	consume     func(context.Context, *Response) error
	external    ExternalAdmission
	stream      StreamConsumer
	headersOnly bool
}

// execute 业务作用：把编码、发现、发送、状态裁决及解码纳入同一次真实调用，防止业务回调逃离总期限和并发额度。
// 参数说明：
// - ctx：业务调用的父上下文，可携带出站 traceparent 的父链路。
// - operation：私有调用计划，准备器与冻结请求二选一；请求可收紧响应预算，回调只在本次额度内同步执行。
// 返回：完整原始响应与精确失败类别；取消不代替回调和资源真实退出，回调异常不隐式重放请求。
func (c *Client) execute(ctx context.Context, operation callPlan) (response *Response, err error) {
	if c == nil || c.state == nil {
		return nil, ErrClient
	}
	s := c.state
	request := operation.request
	if operation.prepare == nil && (request == nil || request.state == nil || len(request.state.body) > s.config.MaxRequestBytes) {
		s.observe(nil, ErrRequest)
		return nil, ErrRequest
	}
	if ctx == nil {
		s.observe(nil, ErrContext)
		return nil, ErrContext
	}
	if cause := ctx.Err(); cause != nil {
		err = newCallError(ErrContext, cause)
		s.observe(nil, err)
		return nil, err
	}
	if admissionErr := s.admit(); admissionErr != nil {
		s.observe(nil, admissionErr)
		return nil, admissionErr
	}
	// 真实额度覆盖后续所有defer、正文关闭与终态日志，等待取消不能提前归还。
	defer s.release()
	var clientSpan *natelemetry.Span
	var spanStatus uint16
	var releaseRecorder func()
	defer func() {
		if releaseRecorder != nil {
			// 跨度完成后才允许宿主关闭记录器，异常展开也必须归还原借用。
			defer releaseRecorder()
		}
		if clientSpan != nil {
			// 延续原调用的真实责任，响应及正文退出后才提交本次客户端跨度。
			clientSpan.Finish(spanStatus)
		}
	}()
	var observation *observedSelection
	defer func() {
		if observation != nil {
			// 原观察需求随实际响应、正文关闭及终态输出一同退出。
			observation.watch.Close()
		}
	}()
	mainDone := false
	abnormalKind := ErrEncode
	closeStarted, closeDone := false, false
	var outgoing *requestBody
	var incoming io.ReadCloser
	defer func() {
		if !mainDone || incoming != nil && !closeDone {
			_ = recover()
			if incoming != nil && closeStarted && !closeDone {
				err = newCallError(ErrBodyClose, err)
			} else {
				err = newCallError(abnormalKind, err)
			}
		}
		s.observe(response, err)
	}()
	defer func() {
		// RoundTrip可以在返回后异步关闭请求正文，响应结束并不能代替这个独立的真实退出信号。
		if outgoing != nil {
			<-outgoing.done
		}
	}()
	defer func() {
		if incoming != nil {
			closeStarted = true
			if closeErr := incoming.Close(); closeErr != nil {
				err = newCallError(ErrBodyClose, errors.Join(err, closeErr))
			}
			closeDone = true
		}
	}()
	callContext, cancel := context.WithTimeout(ctx, s.config.Timeout)
	defer cancel()
	s.observeCapacityRecovery()
	if cause := callContext.Err(); cause != nil {
		mainDone = true
		return nil, newCallError(ErrContext, cause)
	}
	if c.admission != nil {
		// 在编码、服务发现与网络副作用之前复验借用资格，实际准入回调退出前继续占用原客户端责任。
		abnormalKind = ErrAdmission
		recorder, release, admissionErr := c.admission(callContext)
		releaseRecorder = release
		if admissionErr != nil {
			mainDone = true
			return nil, newCallError(ErrAdmission, admissionErr)
		}
		if recorder != (natelemetry.SpanRecorder{}) {
			callContext = natelemetry.WithSpanRecorder(callContext, recorder)
		}
		if cause := callContext.Err(); cause != nil {
			// 准入回调可能消耗总预算，期限已尽时不再进入业务编码或发现。
			mainDone = true
			return nil, newCallError(ErrContext, cause)
		}
	}
	abnormalKind = ErrEncode
	if operation.prepare != nil {
		request, err = operation.prepare(callContext, s.config.MaxRequestBytes)
		if err != nil {
			mainDone = true
			return nil, err
		}
		if request == nil || request.state == nil || len(request.state.body) > s.config.MaxRequestBytes {
			mainDone = true
			return nil, ErrRequest
		}
	}
	if cause := callContext.Err(); cause != nil {
		mainDone = true
		return nil, newCallError(ErrContext, cause)
	}
	plan := request.state
	if plan.customMethod && !s.httpsOnly {
		// 专用入口冻结的扩展方法不能改变普通池的业务方法约束。
		mainDone = true
		return nil, ErrRequest
	}
	if s.httpsOnly && !strings.HasPrefix(plan.target, "https://") {
		// 专属 TLS 信任或客户端身份只能用于明确 HTTPS，服务名或普通明文不能进入传输。
		mainDone = true
		return nil, ErrRequest
	}
	sendHeaders, span, sendHeaderErr := outboundTraceHeaders(callContext, plan.method, plan.headers)
	clientSpan = span
	if sendHeaderErr != nil {
		mainDone = true
		return nil, sendHeaderErr
	}
	abnormalKind = ErrDiscovery
	target, resolveErr := s.resolveTarget(callContext, plan)
	if resolveErr != nil {
		mainDone = true
		return nil, resolveErr
	}
	observation = target.observed
	var body io.Reader
	if len(plan.body) > 0 {
		outgoing = newRequestBody(plan.body)
		body = outgoing
	}
	rawRequest, buildErr := http.NewRequestWithContext(callContext, plan.method, target.url.String(), body)
	if buildErr != nil {
		// 尚未把正文交给传输，构造拒绝时由本调用解除自己的内存读取责任。
		if outgoing != nil {
			_ = outgoing.Close()
		}
		mainDone = true
		return nil, newCallError(ErrRequest, buildErr)
	}
	rawRequest.Header = sendHeaders
	rawRequest.ContentLength = int64(len(plan.body))
	// 不提供正文重放工厂，组件只调用一次RoundTrip；不把底层错误当成确定未发送。
	rawRequest.GetBody = nil
	if cause := callContext.Err(); cause != nil {
		if outgoing != nil {
			_ = outgoing.Close()
		}
		mainDone = true
		return nil, newCallError(ErrContext, cause)
	}
	abnormalKind = ErrTransport
	raw, transportErr := s.roundTrip(rawRequest, target, operation.external, func(received *http.Response) {
		if received != nil {
			incoming = received.Body
			if received.StatusCode >= 100 && received.StatusCode <= 999 {
				spanStatus = uint16(received.StatusCode)
			}
		}
	})
	if transportErr != nil {
		mainDone = true
		if errors.Is(transportErr, ErrAdmission) && !errors.Is(transportErr, ErrTransport) {
			// 没有移交传输的正文仍由本调用持有，发现门禁拒绝不能留下等待传输关闭的责任。
			if outgoing != nil {
				_ = outgoing.Close()
			}
			return nil, transportErr
		}
		return nil, newCallError(ErrTransport, errors.Join(transportErr, callContext.Err()))
	}
	abnormalKind = ErrResponse
	if raw == nil || incoming == nil || raw.StatusCode < 200 || raw.StatusCode > 999 || len(raw.Proto) > 16 {
		mainDone = true
		return nil, ErrResponse
	}
	if operation.headersOnly {
		// 接收端用响应头完成确认时不依赖正文内容，仍由本调用实际关闭已借入的响应体。
		mainDone = true
		response = &Response{
			StatusCode: raw.StatusCode,
			Proto:      strings.Clone(raw.Proto),
		}
		var statusErr error
		if raw.StatusCode < 200 || raw.StatusCode >= 300 {
			statusErr = &StatusError{StatusCode: raw.StatusCode}
		}
		budget := responseHeaderBudget{}
		headers, err := freezeResponseHeaders(raw.Header, &budget)
		if err != nil {
			return response, errors.Join(statusErr, err)
		}
		response.Headers = headers
		return response, statusErr
	}
	responseLimit := s.config.MaxResponseBytes
	if plan.maxResponseBytes > 0 {
		responseLimit = min(responseLimit, plan.maxResponseBytes)
	}
	// 先校验声明长度再实际限量读取，避免超限或缺失长度的证据被调用方当作完整响应。
	// HEAD 和无正文状态的 Content-Length 描述目标表示，本次实际读取仍遵守同一预算。
	if plan.method != http.MethodHead && raw.StatusCode != http.StatusNotModified && raw.StatusCode != http.StatusNoContent && raw.ContentLength > int64(responseLimit) {
		mainDone = true
		return nil, ErrResponseLimit
	}
	if operation.stream != nil && raw.StatusCode >= 200 && raw.StatusCode < 300 {
		// 流读取提前结束时保留原调用对正文的真正关闭责任，不能把 reader 或额度交给外部。
		response, err = readStreamResponse(callContext, raw, responseLimit, operation.stream)
		mainDone = true
		return response, err
	}
	data, readErr := io.ReadAll(io.LimitReader(&responseReader{
		ctx:    callContext,
		reader: incoming,
	}, int64(responseLimit)+1))
	if len(data) > responseLimit {
		mainDone = true
		return nil, ErrResponseLimit
	}
	if readErr != nil {
		mainDone = true
		return nil, newCallError(ErrResponse, errors.Join(readErr, callContext.Err()))
	}
	budget := responseHeaderBudget{}
	headers, headerErr := freezeResponseHeaders(raw.Header, &budget)
	if headerErr != nil {
		mainDone = true
		return nil, headerErr
	}
	trailers, trailerErr := freezeResponseHeaders(raw.Trailer, &budget)
	if trailerErr != nil {
		mainDone = true
		return nil, trailerErr
	}
	response = &Response{
		StatusCode: raw.StatusCode,
		Proto:      strings.Clone(raw.Proto),
		Headers:    headers,
		Trailers:   trailers,
		Body:       data,
	}
	if operation.status != nil {
		abnormalKind = ErrStatus
		if cause := callContext.Err(); cause != nil {
			mainDone = true
			return response, newCallError(ErrContext, cause)
		}
		if statusErr := operation.status(callContext, raw.StatusCode); statusErr != nil {
			mainDone = true
			return response, newCallError(ErrStatus, errors.Join(statusErr, callContext.Err()))
		}
		if cause := callContext.Err(); cause != nil {
			mainDone = true
			return response, newCallError(ErrContext, cause)
		}
	} else if raw.StatusCode < 200 || raw.StatusCode >= 300 {
		mainDone = true
		return response, &StatusError{StatusCode: raw.StatusCode}
	}
	if operation.consume != nil {
		abnormalKind = ErrDecode
		if consumeErr := operation.consume(callContext, response); consumeErr != nil {
			mainDone = true
			return response, consumeErr
		}
	}
	mainDone = true
	return response, nil
}

// Get 业务作用：通过统一请求入口执行普通URL或lb服务GET，复用User-Agent、查询、发现和响应责任规则。
// 参数说明：
// - ctx：同一次调用总预算的父上下文。
// - target：HTTP(S)或lb目标；需要业务请求头或查询集合时使用NewRequest和Do。
// 返回：完整原始响应及固定错误，所有资源真实退出前不返回。
func (c *Client) Get(ctx context.Context, target string) (*Response, error) {
	request, err := NewRequest(RequestConfig{URL: target})
	if err != nil {
		return nil, err
	}
	return c.Do(ctx, request)
}

type responseHeaderBudget struct {
	fields int
	values int
	bytes  int
}

// freezeResponseHeaders 业务作用：在正文完成后保留有限响应头和trailer元数据，拒绝异常别名与无界响应结构。
// 参数说明：
// - headers：传输完成后不再修改的本次响应头。
// - budget：响应头与trailer共同使用的有限保留预算。
// 返回：独立副本；非法内容或共享预算超限拒绝，不输出字段或正文。
func freezeResponseHeaders(headers http.Header, budget *responseHeaderBudget) (http.Header, error) {
	if len(headers) > MaxHeaderFields-budget.fields {
		return nil, ErrResponseLimit
	}
	budget.fields += len(headers)
	result := make(http.Header, len(headers))
	for key, values := range headers {
		if key == "" || len(key) > 128 {
			return nil, ErrResponse
		}
		if len(key) > MaxHeaderBytes-budget.bytes || len(values) > MaxHeaderValues-budget.values {
			return nil, ErrResponseLimit
		}
		budget.bytes += len(key)
		budget.values += len(values)
		for index := 0; index < len(key); index++ {
			value := key[index]
			if !(value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' || value >= '0' && value <= '9' || strings.ContainsRune("!#$%&'*+-.^_`|~", rune(value))) {
				return nil, ErrResponse
			}
		}
		canonical := textproto.CanonicalMIMEHeaderKey(key)
		if _, exists := result[canonical]; exists {
			return nil, ErrResponse
		}
		for _, value := range values {
			if len(value) > MaxHeaderBytes-budget.bytes {
				return nil, ErrResponseLimit
			}
			budget.bytes += len(value)
			for index := 0; index < len(value); index++ {
				if value[index] < 32 && value[index] != '\t' || value[index] == 127 {
					return nil, ErrResponse
				}
			}
		}
		owned := make([]string, len(values))
		for index, value := range values {
			owned[index] = strings.Clone(value)
		}
		result[strings.Clone(canonical)] = owned
	}
	return result, nil
}
