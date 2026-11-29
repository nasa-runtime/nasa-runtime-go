package nasaga_runtime

import (
	"context"
	"errors"
	"net/http"

	"nasa/nabudget"
	outbox "nasa/naoutbox-core"
)

// ErrParticipantResultReceipt 表示协调服务没有提供可使用的持久结果收据。
var ErrParticipantResultReceipt = errors.New("nasaga: participant result receipt unavailable")

// ParticipantResultPublisher 用固定协调端 HTTP 通道交付同源 Outbox 中已提交的结果。
type ParticipantResultPublisher struct {
	client *HTTPClient
}

var _ outbox.OutboxPublisher = (*ParticipantResultPublisher)(nil)

// NewParticipantResultPublisher 业务作用：把 Saga 参与方的结果投递绑定到固定协调服务与实际结果签名身份。
// 参数说明：
// - client：已经安装参与方结果凭据的同一协调端 HTTP 客户端，由应用负责关闭。
// 返回：供同源 Outbox Dispatcher 使用的投递端；零值或无传输资格时拒绝构造。
func NewParticipantResultPublisher(client *HTTPClient) (*ParticipantResultPublisher, error) {
	if client == nil || client.transport == nil || client.capacity == nil {
		return nil, ErrHTTPConfiguration
	}
	return &ParticipantResultPublisher{client: client}, nil
}

// Publish 业务作用：复验持久结果与事件归因，用同一事件原文向协调服务投递一次。
// 参数说明：
// - ctx：原 Dispatcher 的轮次预算与取消树。
// - event：同源 Outbox 中的持久结果事件，包含原始正文和归因。
// 返回：只有已提交和重复提交收据返回成功。明确的合同拒绝进入原终止责任，临时或未知结果保持待投。
func (p *ParticipantResultPublisher) Publish(ctx context.Context, event outbox.OutboxEvent) error {
	if p == nil || p.client == nil || ctx == nil {
		return outbox.NewTransientPublishError(ErrHTTPConfiguration)
	}
	budget, err := nabudget.NewRequest(ctx, p.client.transport.timeout)
	if err != nil {
		return outbox.NewTransientPublishError(err)
	}
	defer budget.Cancel()
	result, trace, err := readParticipantResultEvent(event)
	if canceled := budget.Check(); canceled != nil {
		return outbox.NewTransientPublishError(canceled)
	}
	if err != nil {
		// 持久身份或归因不符时不允许向共享协调服务发送此事件。
		return outbox.NewTerminalPublishError(err)
	}
	permit, err := p.client.beginCall(budget)
	if err != nil {
		return outbox.NewTransientPublishError(err)
	}
	defer permit.Release()
	response, attemptErr := p.client.transport.exchange(budget, http.MethodPost, "/results", result.body, trace, result.eventID)
	if err := budget.Check(); err != nil {
		return outbox.NewTransientPublishError(err)
	}
	status := participantResultReceiptStatus(response)
	if attemptErr == nil {
		switch status {
		case "Committed", "Duplicate", "committed", "duplicate":
			return nil
		}
		return outbox.NewTransientPublishError(ErrParticipantResultReceipt)
	}
	if response.status == http.StatusUnprocessableEntity && (status == "DeterministicReject" || status == "deterministic_reject") {
		// 只有原结果路由交付的协议级确定拒绝才能进入持久终止责任，裸状态码仍可能来自临时代理。
		return outbox.NewTerminalPublishError(attemptErr)
	}
	return outbox.NewTransientPublishError(attemptErr)
}

// readParticipantResultEvent 业务作用：阻止其它 Outbox 角色、租户或聚合借用本结果通道。
// 参数说明：
// - event：原 Outbox 读取的完整事件。
// 返回：复验后的固定结果和精确可选链路。任一持久合同损坏时不交付网络材料。
func readParticipantResultEvent(event outbox.OutboxEvent) (ParticipantResult, string, error) {
	if event.EventType != participantResultType || event.AggregateType != participantResultAggregate ||
		outbox.ValidateEvent(event, outbox.MaxPayloadBytes) != nil {
		return ParticipantResult{}, "", ErrParticipantResult
	}
	trace := ""
	if event.Traceparent != nil {
		trace = *event.Traceparent
		if !validTraceparent(trace) {
			return ParticipantResult{}, "", ErrParticipantResult
		}
	}
	result, err := DecodeParticipantResult(event.Payload, outbox.MaxPayloadBytes)
	if err != nil || result.eventID != event.EventID || result.identity.SagaID != event.AggregateID ||
		result.identity.Definition.TenantID != event.Tenant {
		return ParticipantResult{}, "", ErrParticipantResult
	}
	return result, trace, nil
}

// participantResultReceiptStatus 业务作用：只读取完整、有界、唯一状态的协调端结果收据。
// 参数说明：
// - response：传输完整读取的原 HTTP 响应。
// 返回：合法 JSON 中的状态，缺失、重复、错误类型或正文损坏时返回空值。
func participantResultReceiptStatus(response HTTPResponse) string {
	if !hasSagaJSONContentType(response.headers) || !validJSONDocument(response.body) {
		return ""
	}
	fields, err := protocolObject(response.body, nil)
	if err != nil {
		return ""
	}
	status, err := protocolString(fields["status"])
	if err != nil {
		return ""
	}
	return status
}
