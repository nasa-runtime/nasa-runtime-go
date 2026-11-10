package naoutbox_pgsql

import (
	"bytes"
	"context"
	"database/sql"

	"nasa/naoutbox-core"
	"nasa/natx"
)

const duplicateEvent = `SELECT
 CASE WHEN octet_length(aggregate_type)<=128 THEN aggregate_type ELSE NULL END,
 CASE WHEN octet_length(aggregate_id)<=190 THEN aggregate_id ELSE NULL END,
 CASE WHEN octet_length(event_type)<=128 THEN event_type ELSE NULL END,
 octet_length(payload),CASE WHEN octet_length(payload)<=$2 THEN payload ELSE NULL END,
 CASE WHEN traceparent IS NULL OR octet_length(traceparent)<=64 THEN traceparent ELSE NULL END,
 traceparent IS NOT NULL,
 CASE WHEN octet_length(tenant)<=256 THEN tenant ELSE NULL END,
 CASE WHEN octet_length(channel)<=64 THEN channel ELSE NULL END,
 dispatched,dead,attempts,dead_at_ms,created_at_ms,dispatched_at_ms
 FROM public.outbox_event WHERE event_id=$1 FOR UPDATE`

// verifyDuplicate 业务作用：目标事件身份冲突时只接受完全相同的持久不可变内容，防止同ID异正文被静默接纳。
// 参数说明：
// - ctx：原同源事务预算。
// - conn：当前事务连接。
// - expected：入口已确定租户及正文边界的事件。
// - payloadLimit：当前冻结正文上限。
// - expectedChannel：本次原冻结路由解析的目标通道，历史行不得被重新解释或移动。
// 返回：不可变内容与通道完全相同时nil，内容不同ErrConflict；缺失或损坏事实拒绝，不授予新的业务执行资格。
func verifyDuplicate(ctx context.Context, conn natx.DBTX, expected naoutbox_core.OutboxEvent, payloadLimit int, expectedChannel string) error {
	var aggregateType, aggregateID, eventType, payload, trace, tenant, channel sql.NullString
	var payloadBytes sql.NullInt64
	var tracePresent, dispatched, dead bool
	var attempts, created int64
	var deadAt, dispatchedAt sql.NullInt64
	if err := conn.QueryRowContext(ctx, duplicateEvent, expected.EventID, payloadLimit).Scan(&aggregateType, &aggregateID, &eventType, &payloadBytes, &payload, &trace, &tracePresent, &tenant, &channel, &dispatched, &dead, &attempts, &deadAt, &created, &dispatchedAt); err != nil {
		return err
	}
	// 投影已经限制返回字节；缺失、超限或矛盾状态都不能作为同一持久事件的确认。
	if !aggregateType.Valid || !aggregateID.Valid || !eventType.Valid || !payloadBytes.Valid || payloadBytes.Int64 < 0 || payloadBytes.Int64 > int64(payloadLimit) || !payload.Valid || !tenant.Valid || !channel.Valid || tracePresent && !trace.Valid || dispatched && dead || attempts < 0 || created < 0 || deadAt.Valid && deadAt.Int64 < 0 || dispatchedAt.Valid && dispatchedAt.Int64 < 0 {
		return ErrCorrupt
	}
	stored := naoutbox_core.OutboxEvent{
		EventID:       expected.EventID,
		AggregateType: aggregateType.String,
		AggregateID:   aggregateID.String,
		EventType:     eventType.String,
		Payload:       []byte(payload.String),
		Tenant:        tenant.String,
	}
	if tracePresent {
		stored.Traceparent = &trace.String
	}
	if naoutbox_core.ValidateEvent(stored, payloadLimit) != nil || !naoutbox_core.ValidChannelName(channel.String) {
		return ErrCorrupt
	}
	sameTrace := expected.Traceparent == nil && stored.Traceparent == nil || expected.Traceparent != nil && stored.Traceparent != nil && *expected.Traceparent == *stored.Traceparent
	if stored.AggregateType != expected.AggregateType || stored.AggregateID != expected.AggregateID || stored.EventType != expected.EventType || !bytes.Equal(stored.Payload, expected.Payload) || stored.Tenant != expected.Tenant || channel.String != expectedChannel || !sameTrace {
		return ErrConflict
	}
	return nil
}
