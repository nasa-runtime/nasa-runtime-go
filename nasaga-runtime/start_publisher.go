package nasaga_runtime

import (
	"bytes"
	"context"
	"errors"
	"strconv"

	"nasa/nabudget"
	outbox "nasa/naoutbox-core"
)

var ErrStartEvent = errors.New("nasaga: invalid durable start event")

// StartIntentPublisher 把同源持久 Outbox 的原意图交给固定协调服务，不拥有借入的 HTTPClient。
type StartIntentPublisher struct {
	client *HTTPClient
}

var _ outbox.OutboxPublisher = (*StartIntentPublisher)(nil)

// NewStartIntentPublisher 业务作用：为 Saga 专用 Outbox 通道建立绑定固定协调服务的单事件投递端。
// 参数说明：
// - client：安装了协调服务认证及有限调用责任的 HTTPClient，生命周期仍由调用方负责。
// 返回：供原 Outbox Dispatcher 使用的投递端；缺少有效 client 时不交付。
func NewStartIntentPublisher(client *HTTPClient) (*StartIntentPublisher, error) {
	if client == nil || client.transport == nil || client.capacity == nil {
		return nil, ErrHTTPConfiguration
	}
	return &StartIntentPublisher{client: client}, nil
}

// Publish 业务作用：用实际持久字节投递一次，向 Outbox 交付经核对的协调服务受理证据。
// 参数说明：
// - ctx：原 Dispatcher 轮次的期限和取消树。
// - event：同源 Outbox 保存的精确稳定事件及受信租户。
// 返回：匹配的 Committed 或 Duplicate 才返回 nil；损坏事件报告确定性错误，其余失败保留待投责任。
func (p *StartIntentPublisher) Publish(ctx context.Context, event outbox.OutboxEvent) error {
	if ctx == nil || p == nil || p.client == nil {
		return outbox.NewTransientPublishError(ErrHTTPConfiguration)
	}
	budget, err := nabudget.NewRequest(ctx, p.client.transport.timeout)
	if err != nil {
		return outbox.NewTransientPublishError(err)
	}
	defer budget.Cancel()
	intent, err := readStartEvent(event)
	if canceled := budget.Check(); canceled != nil {
		return outbox.NewTransientPublishError(canceled)
	}
	if err != nil {
		// 持久角色、身份或原正文损坏时停止发送，事件交由原人工审计路径处理。
		return outbox.NewTerminalPublishError(err)
	}
	operation, err := p.client.NewStart(intent, "")
	if err == nil {
		_, err = operation.Attempt(budget)
	}
	if err != nil {
		// 事件可能在上一次进程或租约中已发送，当前拒绝没有资格消除历史上的未知提交。
		return outbox.NewTransientPublishError(err)
	}
	return nil
}

// readStartEvent 业务作用：发送前复验受信租户、聚合和稳定事件身份，持有原 JSON 的独立副本。
// 参数说明：
// - event：已读出的持久事件，包含事件归因和原始负载。
// 返回：可发起并可核对收据的冻结意图；任一持久字段不一致时拒绝。
func readStartEvent(event outbox.OutboxEvent) (StartIntent, error) {
	if event.AggregateType != startIntentAggregate || event.EventType != startIntentEvent ||
		outbox.ValidateEvent(event, outbox.MaxPayloadBytes) != nil || event.EventID != startIntentEventID(event.Payload) {
		return StartIntent{}, ErrStartEvent
	}
	trace := ""
	if event.Traceparent != nil {
		trace = *event.Traceparent
	}
	// 只对独立副本解析和签名，后续投递始终沿用实际存储的字节及原受信归因。
	body := bytes.Clone(event.Payload)
	intent, err := readStartIntent(body, trace)
	if err != nil || intent.identity.TenantID != event.Tenant || intent.identity.SagaID != event.AggregateID {
		return StartIntent{}, ErrStartEvent
	}
	return intent, nil
}

// readStartIntent 业务作用：恢复原协议身份与可选业务期限，使跨进程回执按精确意图确认。
// 参数说明：
// - body：当前意图独占的持久 JSON 字节。
// - trace：原 Outbox 持久链路上下文。
// 返回：验证后的意图，沿用原字节；身份、可选字段或载荷合同不完整时拒绝。
func readStartIntent(body []byte, trace string) (StartIntent, error) {
	if !validJSONDocument(body) {
		return StartIntent{}, ErrStartEvent
	}
	fields, err := protocolObject(body, []string{
		"tenant_id", "saga_id", "workflow", "definition_version", "expected_definition_digest",
		"business_key", "trigger_id", "deadline_at_ms", "input", "payload",
	})
	if err != nil {
		return StartIntent{}, ErrStartEvent
	}
	var identity StartIdentity
	var trigger string
	for _, field := range []struct {
		key  string
		dest *string
	}{
		{
			key:  "tenant_id",
			dest: &identity.TenantID,
		},
		{
			key:  "saga_id",
			dest: &identity.SagaID,
		},
		{
			key:  "workflow",
			dest: &identity.Workflow,
		},
		{
			key:  "business_key",
			dest: &identity.BusinessKey,
		},
		{
			key:  "trigger_id",
			dest: &trigger,
		},
	} {
		value, err := protocolString(fields[field.key])
		if err != nil {
			return StartIntent{}, ErrStartEvent
		}
		*field.dest = value
	}
	version, err := strconv.ParseUint(string(bytes.TrimSpace(fields["definition_version"])), 10, 32)
	if err != nil {
		return StartIntent{}, ErrStartEvent
	}
	identity.DefinitionVersion = uint32(version)
	digest, err := optionalString(fields["expected_definition_digest"])
	if err != nil || digest.Present && !lowerHex(digest.Value, 64) {
		return StartIntent{}, ErrStartEvent
	}
	identity.ExpectedDefinitionDigest = digest.Value
	deadline, err := optionalMillis(fields["deadline_at_ms"])
	if err != nil || !validStartIdentity(identity, trigger, trace) {
		return StartIntent{}, ErrStartEvent
	}
	payload := bytes.TrimSpace(fields["payload"])
	input := bytes.TrimSpace(fields["input"])
	if len(payload) != 0 && !bytes.Equal(payload, []byte("null")) {
		// Rust 的可选 input 可以显式为 null；仅有实际输入的双入口才会改变业务选择。
		if len(input) != 0 && !bytes.Equal(input, []byte("null")) {
			return StartIntent{}, ErrStartEvent
		}
		if _, err := DecodePayload(payload, outbox.MaxPayloadBytes); err != nil {
			return StartIntent{}, ErrStartEvent
		}
	}
	return freezeStartIntent(body, identity, deadline, trace), nil
}
