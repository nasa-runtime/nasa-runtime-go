package nasaga_runtime

import (
	"context"
	"errors"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"nasa/nabudget"
)

var (
	ErrStartBusy = errors.New("nasaga: this start operation already has an active attempt")
	ErrSnapshot  = errors.New("nasaga: unconfirmed instance snapshot")
)

// HTTPClient 拥有单一受信目标的控制面传输；创建收据与实例读取分别按自身合同校验。
type HTTPClient struct {
	transport *HTTPTransport
	capacity  *nabudget.Budget
}

// StartState 是同一冻结意图全部尝试的累计结果，不由最后一次 HTTP 状态独立决定。
type StartState string

const (
	StartUnsent    StartState = "Unsent"
	StartRejected  StartState = "Rejected"
	StartUnknown   StartState = "Unknown"
	StartConfirmed StartState = "Confirmed"
)

// StartProgress 是同一锁内读取的累计事实；Attempts 统计取得串行资格的 Attempt 调用，包括本地拒绝。
type StartProgress struct {
	State           StartState
	Attempts        uint64
	InFlight        bool
	LastDisposition AttemptDisposition
	LastHTTPStatus  int
}

// StartError 同时保留本次失败和累计意图状态，避免确定拒绝覆盖更早的未知结果。
type StartError struct {
	State   StartState
	Attempt *HTTPError
}

// Error 业务作用：明确区分累计业务结果与最后一次 HTTP 尝试，防止丢失先前未知事实。
// 参数说明: 无。
// 返回：仅含状态分类的脱敏文本，不含业务身份与请求正文。
func (e *StartError) Error() string {
	return "nasaga: start state=" + string(e.State) + "; " + e.Attempt.Error()
}

// Unwrap 业务作用：允许上层检查单次 HTTP 分类与预算哨兵，同时保留 StartError 的累计状态。
// 参数说明: 无。
// 返回：本次 HTTPError，不授予清除累计 Unknown 的资格。
func (e *StartError) Unwrap() error {
	return e.Attempt
}

// StartOperation 的值副本共享同一意图和尝试账本，重复调用不会创建新业务身份。
type StartOperation struct {
	state *startOperationState
}

type startOperationState struct {
	mu             sync.Mutex
	client         *HTTPClient
	intent         StartIntent
	expectedDigest string
	progress       StartProgress
	receipt        StartReceipt
}

// NewHTTPClient 业务作用：为类型化控制面调用建立独占传输，固定目标与出站认证权。
// 参数说明：
// - config：与 HTTPTransport 相同的目标、认证、预算、容量及 TLS 信任配置。
// 返回：支持冻结启动与实例读取的 client；配置非法时不创建可发送实例。
func NewHTTPClient(config HTTPTransportConfig) (*HTTPClient, error) {
	transport, err := NewHTTPTransport(config)
	if err != nil {
		return nil, err
	}
	capacity, err := nabudget.New(int64(config.MaxInFlight))
	if err != nil {
		return nil, ErrHTTPConfiguration
	}
	return &HTTPClient{
		transport: transport,
		capacity:  capacity,
	}, nil
}

// NewStart 业务作用：绑定一次冻结意图与唯一目标，建立跨尝试保留 Unknown 的本地账本。
// 参数说明：
// - intent：已经冻结的启动正文、身份、期限与链路；不得通过新建意图绕过未知结果。
// - expectedRequestDigest：已有权威证据中的语义摘要，没有时传空字符串；不能传本地正文摘要替代。
// 返回：尚未发送的操作句柄；零值意图、容量或摘要非法时拒绝，不发送 HTTP。
func (c *HTTPClient) NewStart(intent StartIntent, expectedRequestDigest string) (*StartOperation, error) {
	if c == nil || c.transport == nil || len(intent.body) == 0 ||
		(expectedRequestDigest != "" && !lowerHex(expectedRequestDigest, 64)) {
		return nil, ErrStartRequest
	}
	if len(intent.body) > c.transport.signer.maximum {
		return nil, ErrBodyTooLarge
	}
	return &StartOperation{
		state: &startOperationState{
			client:         c,
			intent:         intent,
			expectedDigest: expectedRequestDigest,
			progress: StartProgress{
				State: StartUnsent,
			},
		},
	}, nil
}

// Attempt 业务作用：串行发送同一业务意图的新签名尝试，只有匹配权威收据才能解除累计 Unknown。
// 参数说明：
// - budget：整个业务调用复用的有限总预算；每次尝试不能获得新的总期限。
// 返回：匹配 Committed/Duplicate 后缓存并返回收据；失败返回包含累计状态的 StartError，不自动重试或补偿。
func (o StartOperation) Attempt(budget *nabudget.RequestBudget) (StartReceipt, error) {
	if o.state == nil {
		return StartReceipt{}, &StartError{
			State:   StartUnsent,
			Attempt: httpLocalFailure(ErrStartRequest),
		}
	}
	s := o.state
	s.mu.Lock()
	if s.progress.State == StartConfirmed {
		receipt := s.receipt
		s.mu.Unlock()
		return receipt, nil
	}
	// 同一意图只有一个在途尝试，避免迟到的拒绝覆盖已确认收据或并发扩大副作用窗口。
	if s.progress.InFlight || s.progress.Attempts == ^uint64(0) {
		state := s.progress.State
		s.mu.Unlock()
		return StartReceipt{}, &StartError{
			State:   state,
			Attempt: httpLocalFailure(ErrStartBusy),
		}
	}
	s.progress.InFlight = true
	s.progress.Attempts++
	s.mu.Unlock()
	permit, err := s.client.beginCall(budget)
	var response HTTPResponse
	if err == nil {
		defer permit.Release()
		response, err = s.client.transport.Exchange(budget, http.MethodPost, "/instances", s.intent.body, s.intent.trace)
	}
	var receipt StartReceipt
	if err == nil {
		// 2xx 传输完整仍不等于创建事实；必须先校验状态码、文档合同与全部冻结身份。
		if !jsonResponse(response) {
			err = httpUnknownFailure(response.status, ErrStartReceipt)
		} else {
			receipt, err = s.intent.VerifyReceipt(response.body, s.client.transport.maximum, s.expectedDigest)
			if err != nil {
				err = httpUnknownFailure(response.status, ErrStartReceipt)
			}
		}
	}
	if err == nil {
		if expired := budget.Check(); expired != nil {
			err = httpUnknownFailure(response.status, expired)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.progress.InFlight = false
	if err == nil {
		// 权威证据验证完成后再发布终态；后续调用只复用本地确认事实，不再发送创建请求。
		s.receipt = receipt
		s.progress.State = StartConfirmed
		s.progress.LastDisposition = ""
		s.progress.LastHTTPStatus = response.status
		return receipt, nil
	}
	var attempt *HTTPError
	if !errors.As(err, &attempt) {
		attempt = httpUnknownFailure(0, nil)
	}
	s.progress.LastDisposition = attempt.Disposition
	s.progress.LastHTTPStatus = attempt.StatusCode
	// 后一次拒绝只说明后一次没有接受，不能消除更早请求可能已提交的责任。
	if attempt.Disposition == AttemptUnknown {
		s.progress.State = StartUnknown
	} else if attempt.Disposition == AttemptRejected && s.progress.State != StartUnknown {
		s.progress.State = StartRejected
	}
	return StartReceipt{}, &StartError{
		State:   s.progress.State,
		Attempt: attempt,
	}
}

// Progress 业务作用：同时观察累计状态和在途资格，避免把未完成尝试解释为最终拒绝。
// 参数说明: 无。
// 返回：独立事实快照；零值句柄为 Unsent，InFlight 为 true 时本次网络结果尚未发布。
func (o StartOperation) Progress() StartProgress {
	if o.state == nil {
		return StartProgress{State: StartUnsent}
	}
	o.state.mu.Lock()
	defer o.state.mu.Unlock()
	return o.state.progress
}

// String 业务作用：允许记录操作存在而不输出冻结正文、身份与收据材料。
// 参数说明: 无。
// 返回：固定的操作类型名称。
func (o StartOperation) String() string {
	return "nasaga.StartOperation"
}

// GoString 业务作用：阻止详细格式化展开共享操作账本。
// 参数说明: 无。
// 返回：与 String 相同的脱敏名称。
func (o StartOperation) GoString() string {
	return o.String()
}

// Get 业务作用：从固定协调目标读取指定租户实例，只交付身份匹配的完整快照。
// 参数说明：
// - budget：跨尝试复用的总预算。
// - tenantID：合法租户身份，作为独立路径段编码。
// - sagaID：合法实例身份，作为独立路径段编码。
// - traceparent：可选合法链路上下文。
// 返回：完整快照；缺失、身份错配或损坏响应返回错误，不修改任何 StartOperation 的累计状态。
func (c *HTTPClient) Get(budget *nabudget.RequestBudget, tenantID, sagaID, traceparent string) (Snapshot, error) {
	if c == nil || c.transport == nil || !validOpaque(tenantID, 256) || !validOpaque(sagaID, 256) {
		return Snapshot{}, httpLocalFailure(ErrSnapshot)
	}
	permit, err := c.beginCall(budget)
	if err != nil {
		return Snapshot{}, err
	}
	defer permit.Release()
	route := "/instances/" + url.PathEscape(tenantID) + "/" + url.PathEscape(sagaID)
	response, err := c.transport.Exchange(budget, http.MethodGet, route, nil, traceparent)
	if err != nil {
		return Snapshot{}, err
	}
	return acceptInstanceSnapshot(budget, response, tenantID, sagaID)
}

// acceptInstanceSnapshot 业务作用：把当前 HTTP 响应绑定到发起请求的原实例，确认后才向业务交付事实。
// 参数说明：
// - budget：包括业务解码在内的原请求期限。
// - response：传输完整读取的 HTTP 响应。
// - tenantID：请求路径中的租户。
// - sagaID：请求路径中的实例。
// 返回：完整且身份一致的快照。无可核对结果或期限已经结束时保留 Unknown。
func acceptInstanceSnapshot(budget *nabudget.RequestBudget, response HTTPResponse, tenantID, sagaID string) (Snapshot, error) {
	if !jsonResponse(response) || !validJSONDocument(response.body) {
		return Snapshot{}, httpUnknownFailure(response.status, ErrSnapshot)
	}
	snapshot, err := decodeSnapshot(response.body)
	// 跨租户或其它实例的成功文档不能用于确认本次请求结果。
	if err != nil || snapshot.TenantID != tenantID || snapshot.SagaID != sagaID {
		return Snapshot{}, httpUnknownFailure(response.status, ErrSnapshot)
	}
	if err := budget.Check(); err != nil {
		return Snapshot{}, httpUnknownFailure(response.status, err)
	}
	return snapshot, nil
}

// Close 业务作用：停止新控制面调用，先等待网络与业务解码退出，再关闭拥有的传输。
// 参数说明：
// - ctx：本次排干观察的取消与期限。
// 返回：全部请求退出时成功；等待超时不清除操作的 Unknown，也不撤销服务端责任。
func (c *HTTPClient) Close(ctx context.Context) error {
	if c == nil || c.transport == nil || c.capacity == nil || ctx == nil {
		return ErrHTTPConfiguration
	}
	// 完整调用持有名额直至校验退出，先关闭该层准入，不能用网络排干替代业务事实发布的结束。
	c.capacity.Close()
	if err := c.capacity.Wait(ctx); err != nil {
		return err
	}
	return c.transport.Close(ctx)
}

// beginCall 业务作用：在编码、网络与解析开始前取得完整调用名额，防止解析阶段绕过并发上限。
// 参数说明：
// - budget：已存在的有限总预算。
// 返回：由调用入口在最终校验退出后释放的许可；无预算、关闭或容量不足立即拒绝。
func (c *HTTPClient) beginCall(budget *nabudget.RequestBudget) (*nabudget.Permit, error) {
	if c == nil || c.capacity == nil || budget == nil || budget.Context() == nil {
		return nil, httpLocalFailure(ErrHTTPConfiguration)
	}
	if err := budget.Check(); err != nil {
		return nil, httpLocalFailure(err)
	}
	permit, err := c.capacity.TryAcquire(1)
	if err != nil {
		return nil, httpLocalFailure(err)
	}
	return permit, nil
}

// InFlight 业务作用：观测完整控制面调用的容量责任，包含网络结束后的业务解码阶段。
// 参数说明: 无。
// 返回：独立预算快照，不包含调用方已经取得并长期持有的响应对象。
func (c *HTTPClient) InFlight() nabudget.Snapshot {
	return c.capacity.Snapshot()
}

// String 业务作用：防止格式化 client 时展开其内部目标与认证配置。
// 参数说明: 无。
// 返回：固定的 client 名称。
func (c HTTPClient) String() string {
	return "nasaga.HTTPClient"
}

// GoString 业务作用：阻止详细格式化输出内部传输资源。
// 参数说明: 无。
// 返回：与 String 相同的脱敏名称。
func (c HTTPClient) GoString() string {
	return c.String()
}

// jsonResponse 业务作用：在业务解析前确认控制面使用唯一的 UTF-8 JSON 成功投影。
// 参数说明：
// - response：已完整读取并有界保存的传输响应。
// 返回：状态为 200 且 Content-Type 唯一并声明 application/json 时为 true。
func jsonResponse(response HTTPResponse) bool {
	return response.status == http.StatusOK && hasSagaJSONContentType(response.headers)
}

// hasSagaJSONContentType 业务作用：让成功投影和确定拒绝收据共用同一 JSON 媒体类型合同。
// 参数说明：
// - headers：完整有界响应的原始头。
// 返回：只有唯一 application/json 响应头且字符集合法时为真。
func hasSagaJSONContentType(headers http.Header) bool {
	values := headers.Values("Content-Type")
	if len(values) != 1 {
		return false
	}
	media, params, err := mime.ParseMediaType(values[0])
	return err == nil && media == "application/json" && (params["charset"] == "" || strings.EqualFold(params["charset"], "utf-8"))
}
