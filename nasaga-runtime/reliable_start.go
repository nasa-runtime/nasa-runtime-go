package nasaga_runtime

import (
	"context"
	"errors"

	"github.com/google/uuid"

	outbox "nasa/naoutbox-core"
)

const (
	startIntentAggregate = "SagaStartIntent"
	startIntentEvent     = "saga.start.requested"
)

var ErrStartEnqueue = errors.New("nasaga: invalid transactional start intent or tenant")

// TransactionalStartOutbox 是同源 MySQL 或 PostgreSQL Outbox 的事务内追加职责。
type TransactionalStartOutbox interface {
	// AppendTransactionalWithContext 业务作用：在当前同源业务事务中保存受信租户的事件。
	// 参数说明：
	// - ctx：拥有同一真实数据源事务的原业务 context。
	// - tenant：已经认证的业务租户。
	// - event：已经冻结的可靠发起事件。
	// 返回：追加语句确认时成功，业务事务仍需提交。缺失或跨源事务必须拒绝。
	AppendTransactionalWithContext(ctx context.Context, tenant outbox.OutboxWriteContext, event outbox.OutboxEvent) error
}

// EnqueueStart 业务作用：将原始发起意图加入当前业务事务，使提交后的协调服务投递拥有同一个持久身份。
// 参数说明：
// - ctx：携带本次业务写入的原同源事务。
// - writer：该源的持久事务 Outbox。
// - tenant：由原业务入口认证的租户范围，必须与冻结发起意图一致。
// - intent：发起请求的原正文、标识与可选链路上下文。
// 返回：成功追加后返回稳定 UUID。外层事务负责最终提交，任一错误应返回给事务调用方。
func EnqueueStart(ctx context.Context, writer TransactionalStartOutbox, tenant outbox.OutboxWriteContext, intent StartIntent) (string, error) {
	if ctx == nil || writer == nil || len(intent.body) == 0 || tenant.Tenant() == "" || tenant.Tenant() != intent.identity.TenantID {
		// 只有同一受信业务租户可以持久化此意图，避免发布端拿到其它租户的待投请求。
		return "", ErrStartEnqueue
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if len(intent.body) > outbox.MaxPayloadBytes {
		// 大于持久 Outbox 容量时在复制前拒绝，原意图可保留给业务调用方处理。
		return "", ErrBodyTooLarge
	}
	event := outbox.OutboxEvent{
		EventID:       startIntentEventID(intent.body),
		AggregateType: startIntentAggregate,
		AggregateID:   intent.identity.SagaID,
		EventType:     startIntentEvent,
		Payload:       intent.Body(),
		Tenant:        tenant.Tenant(),
	}
	if intent.trace != "" {
		trace := intent.trace
		event.Traceparent = &trace
	}
	// 按持久 Outbox 的聚合键与负载预算审计，任何不完整事件都不能进入同事务追加。
	if err := outbox.ValidateEvent(event, outbox.MaxPayloadBytes); err != nil {
		return "", err
	}
	if err := writer.AppendTransactionalWithContext(ctx, tenant, event); err != nil {
		return "", err
	}
	return event.EventID, nil
}

// startIntentEventID 业务作用：使已冻结的可靠发起正文具有和原 Outbox 协议相同的可复验身份。
// 参数说明：
// - body：实际保存及签名的原 JSON 字节。
// 返回：OID 命名空间内的标准 UUIDv5，同一正文在重投中产生相同标识。
func startIntentEventID(body []byte) string {
	return uuid.NewSHA1(uuid.NameSpaceOID, body).String()
}
