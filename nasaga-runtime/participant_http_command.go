package nasaga_runtime

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	"nasa/nabudget"
)

// ParticipantHTTPCommandOptions 固定命令入口的认证、执行、运行资格和真实请求容量。
type ParticipantHTTPCommandOptions struct {
	Authenticator   *ParticipantHTTPAuthenticator
	Executor        *ParticipantExecutor
	Capabilities    *CapabilitySet
	Ready           func() bool
	RequestTimeout  time.Duration
	MaxCommandBytes int
	MaxPayloadBytes int
	MaxInFlight     int
}

// ParticipantHTTPCommandHandler 在原字节验签和参与方事务确认后生成协调端可识别的命令收据。
type ParticipantHTTPCommandHandler struct {
	authenticator *ParticipantHTTPAuthenticator
	executor      *ParticipantExecutor
	ready         func() bool
	capacity      *nabudget.Budget
	timeout       time.Duration
	envelopeLimit int
	payloadLimit  int
}

// NewParticipantHTTPCommandHandler 业务作用：把固定命令地址、准入和同一执行器绑定到受限 HTTP 路由。
// 参数说明：
// - options：验签器、参与方执行器、可选的整批能力校验、应用运行资格、请求期限及正文和在途上限。
// 返回：有固定路径的命令处理器。协调端未绑定或预算不合法时拒绝启用。
func NewParticipantHTTPCommandHandler(options ParticipantHTTPCommandOptions) (*ParticipantHTTPCommandHandler, error) {
	if options.Authenticator == nil || options.Executor == nil || options.Executor.inbox == nil || options.Ready == nil ||
		options.RequestTimeout <= 0 || options.RequestTimeout > nabudget.MaxRequestDuration ||
		!validPayloadLimit(options.MaxCommandBytes) || !validPayloadLimit(options.MaxPayloadBytes) ||
		options.MaxPayloadBytes > options.MaxCommandBytes || options.MaxInFlight <= 0 {
		return nil, ErrParticipantExecutionConfig
	}
	credential, trusted := options.Authenticator.credentials[options.Executor.producer]
	if !trusted || options.MaxCommandBytes > credential.maximum {
		// 路由与执行器必须绑定同一协调端，接收容量不能超出该签名合同。
		return nil, ErrParticipantExecutionConfig
	}
	if options.Capabilities != nil && !options.Capabilities.matchesCommandHandler(options.Authenticator.path, options.Executor) {
		// 声明中的每一条路由和阶段必须能被同一处理器执行，未实现的阶段不能开始续租。
		return nil, ErrParticipantExecutionConfig
	}
	capacity, err := nabudget.New(int64(options.MaxInFlight))
	if err != nil {
		return nil, ErrParticipantExecutionConfig
	}
	authenticator := *options.Authenticator
	executor := *options.Executor
	return &ParticipantHTTPCommandHandler{
		authenticator: &authenticator,
		executor:      &executor,
		ready:         options.Ready,
		capacity:      capacity,
		timeout:       options.RequestTimeout,
		envelopeLimit: options.MaxCommandBytes,
		payloadLimit:  options.MaxPayloadBytes,
	}, nil
}

// matchesCommandHandler 业务作用：核对将要广告的整批步骤、路径与冻结命令执行能力完全一致。
// 参数说明：
// - path：HTTP 处理器实际授权的命令路径。
// - executor：已经准备同源事务的唯一命令执行器。
// 返回：每条已声明步骤都拥有定义要求的阶段实现时为真，主机启动前即可验证。
func (s *CapabilitySet) matchesCommandHandler(path string, executor *ParticipantExecutor) bool {
	if s == nil || s.state == nil {
		return false
	}
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	if len(s.state.members) != len(executor.steps) {
		return false
	}
	for _, member := range s.state.members {
		doc := member.document
		step := executor.steps[capabilityStepKey{
			definition: DefinitionKey{
				TenantID: doc.Tenant,
				Workflow: doc.Workflow,
				Version:  doc.DefinitionVersion,
			},
			step: doc.Step,
		}]
		if path != doc.EffectiveSagaBasePath+"/commands" || step.digest != member.definitionSeal ||
			doc.Compensation == DefinitionCompensable && step.compensate == nil ||
			doc.CancelMode == DefinitionExternallyCancellable && step.cancel == nil ||
			doc.ResolutionMode != nil && *doc.ResolutionMode == DefinitionResolvePoll && step.resolve == nil {
			return false
		}
	}
	return true
}

// Path 业务作用：交付应用须按原样挂载并对外广告的命令路径。
// 参数说明: 无。
// 返回：已验证的命令路径；未准备的处理器返回空字符串。
func (h *ParticipantHTTPCommandHandler) Path() string {
	if h == nil || h.authenticator == nil {
		return ""
	}
	return h.authenticator.path
}

// Close 业务作用：永久关闭新 HTTP 命令准入，并等待已受理请求释放真实执行责任。
// 参数说明：
// - ctx：调用方允许等待实际退出的期限。
// 返回：容量内所有请求退出后成功。等待超时时仍可再次等待，既有处理继续使用原期限。
func (h *ParticipantHTTPCommandHandler) Close(ctx context.Context) error {
	if h == nil || h.capacity == nil {
		return nil
	}
	// 先关闭请求准入再排干，原执行未实际退出前不释放其本地依赖。
	h.capacity.Close()
	return h.capacity.Wait(ctx)
}

// ServeHTTP 业务作用：对有界原文验签、占用共享重放记录、分派准确阶段并返回持久收据。
// 参数说明：
// - w：发送固定协议状态，不暴露请求正文、凭据和内部错误。
// - request：携带真实路径、原请求头、命令字节和请求期限的 HTTP 请求。
// 返回：通过 HTTP 返回已提交、重复或明确拒绝，未确认事务一律保留协调端责任。
func (h *ParticipantHTTPCommandHandler) ServeHTTP(w http.ResponseWriter, request *http.Request) {
	if h.Path() == "" || request.URL.EscapedPath() != h.Path() {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if request.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	// 未开放业务的副本不得消耗认证 nonce 或接收业务事务。
	if !h.ready() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	budget, err := nabudget.NewRequest(request.Context(), h.timeout)
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	defer budget.Cancel()
	permit, err := h.capacity.TryAcquire(1)
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	defer permit.Release()
	if request.ContentLength > int64(h.envelopeLimit) {
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		return
	}
	// 原始 HTTP 读也占用同一实际额度与期限；支持原生读期限的监听器可中断慢正文。
	if err := http.NewResponseController(w).SetReadDeadline(budget.Deadline()); err != nil && !errors.Is(err, http.ErrNotSupported) {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, request.Body, int64(h.envelopeLimit)))
	if err != nil {
		var limit *http.MaxBytesError
		switch {
		case errors.As(err, &limit):
			w.WriteHeader(http.StatusRequestEntityTooLarge)
		case budget.Check() != nil:
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
		return
	}
	if !h.ready() || budget.Check() != nil {
		// 慢正文可能跨过一次失权或停机，收到原文后复验才允许消费共享 nonce。
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	producer, err := h.authenticator.Authenticate(budget, request.URL.EscapedPath(), request.Header, body)
	if err != nil {
		switch {
		case errors.Is(err, ErrParticipantHTTPUnauthorized):
			w.WriteHeader(http.StatusUnauthorized)
		case errors.Is(err, ErrParticipantHTTPReplay):
			w.WriteHeader(http.StatusConflict)
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		return
	}
	if !h.ready() {
		// 共享重放记录可能等待数据库，旧就绪证据不能跨过等待授权业务执行。
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	command, err := DecodeParticipantCommand(body, h.envelopeLimit, h.payloadLimit)
	if err != nil {
		if errors.Is(err, errParticipantCommandEffect) {
			// 已认证且可解析的命令若自报身份与派生冲突，保留确定拒绝供协调端隔离原事件。
			writeParticipantHTTPReceipt(w, http.StatusUnprocessableEntity, `{"status":"DeterministicReject"}`)
		} else {
			w.WriteHeader(http.StatusBadRequest)
		}
		return
	}
	if singleSagaHTTPHeader(request.Header, "x-saga-event-id") != command.identity.CommandID {
		w.WriteHeader(http.StatusUnprocessableEntity)
		return
	}
	traceparent := singleSagaHTTPHeader(request.Header, "traceparent")
	if !validTraceparent(traceparent) {
		traceparent = ""
	}
	delivery, err := h.executor.dispatchCommand(budget.Context(), producer, command, traceparent)
	// 只有执行器已经复验原事务提交后才发成功收据；未知结果继续重投同一原命令。
	switch {
	case errors.Is(err, ErrParticipantExecutionContract):
		writeParticipantHTTPReceipt(w, http.StatusUnprocessableEntity, `{"status":"DeterministicReject"}`)
	case err != nil:
		w.WriteHeader(http.StatusServiceUnavailable)
	case delivery == ParticipantDeliveryCommitted:
		writeParticipantHTTPReceipt(w, http.StatusOK, `{"status":"Committed"}`)
	case delivery == ParticipantDeliveryDuplicate:
		writeParticipantHTTPReceipt(w, http.StatusOK, `{"status":"Duplicate"}`)
	default:
		w.WriteHeader(http.StatusServiceUnavailable)
	}
}

// dispatchCommand 业务作用：按原命令阶段和冻结步骤能力选择唯一的执行裁决。
// 参数说明：
// - ctx：本次请求传到事务层的独立范围。
// - producer：当前请求的认证协调端。
// - command：身份与原正文已经复验的命令。
// - traceparent：原收据的可选合法链路。
// 返回：实际提交或重复；缺失实现或阶段不匹配时返回合同错误。
func (p *ParticipantExecutor) dispatchCommand(ctx context.Context, producer string, command ParticipantCommand, traceparent string) (ParticipantDelivery, error) {
	switch identity := command.identity; identity.Phase {
	case ParticipantExecute:
		return p.Execute(ctx, producer, command, traceparent)
	case ParticipantCompensate:
		return p.Compensate(ctx, producer, command, traceparent)
	case ParticipantResolve:
		return p.Resolve(ctx, producer, command, traceparent)
	case ParticipantCancel:
		step := p.steps[capabilityStepKey{
			definition: identity.Definition,
			step:       identity.Step,
		}]
		switch step.cancelMode {
		case DefinitionLocalFenceable:
			return p.CancelLocal(ctx, producer, command, traceparent)
		case DefinitionExternallyCancellable:
			return p.CancelExternal(ctx, producer, command, traceparent)
		}
	}
	return 0, ErrParticipantExecutionContract
}

// writeParticipantHTTPReceipt 业务作用：以封闭的原协议 JSON 确认协调端可识别的裁决。
// 参数说明：
// - w：当前请求的响应连接。
// - code：裁决对应的原 HTTP 状态。
// - body：固定收据中允许的协议正文。
// 返回：无返回值。写入未到达对端时，原持久事实仍可由重投查证。
func writeParticipantHTTPReceipt(w http.ResponseWriter, code int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = io.WriteString(w, body)
}
