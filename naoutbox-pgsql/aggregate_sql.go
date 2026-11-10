package naoutbox_pgsql

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"nasa/naoutbox-core"
	"nasa/natx"
)

// AggregateDispatchIndexSchema由宿主对已有表显式迁移，轮转入口不隐式创建或替换访问路径。
const AggregateDispatchIndexSchema = `CREATE INDEX outbox_aggregate_dispatchable_idx ON public.outbox_event(aggregate_type,aggregate_id,id) WHERE NOT dispatched AND NOT dead;`

const aggregateIndexReady = `SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid=i.indexrelid
 JOIN pg_catalog.pg_am a ON a.oid=c.relam WHERE i.indrelid=to_regclass('public.outbox_event')
 AND i.indexrelid=to_regclass('public.outbox_aggregate_dispatchable_idx') AND i.indisvalid AND i.indisready AND i.indislive
 AND NOT i.indisunique AND i.indnkeyatts=3 AND i.indnatts=3 AND a.amname='btree'
 AND i.indoption[0]=0 AND i.indoption[1]=0 AND i.indoption[2]=0
 AND NOT EXISTS(SELECT 1 FROM generate_series(0,2) AS k(n)
 LEFT JOIN pg_catalog.pg_attribute att ON att.attrelid=i.indrelid AND att.attnum=i.indkey[k.n]
 LEFT JOIN pg_catalog.pg_opclass op ON op.oid=i.indclass[k.n]
 WHERE att.attnum IS NULL OR op.oid IS NULL OR NOT op.opcdefault OR op.opcintype<>att.atttypid
 OR op.opcmethod<>c.relam OR i.indcollation[k.n]<>att.attcollation)
 AND pg_get_indexdef(i.indexrelid,1,true)='aggregate_type' AND pg_get_indexdef(i.indexrelid,2,true)='aggregate_id'
 AND pg_get_indexdef(i.indexrelid,3,true)='id'
 AND regexp_replace(pg_get_expr(i.indpred,i.indrelid),'[()[:space:]]','','g')='NOTdispatchedANDNOTdead')`

const aggregateHeadColumns = `SELECT id,
 CASE WHEN octet_length(event_id) BETWEEN 1 AND 128 THEN event_id ELSE NULL END,
 CASE WHEN octet_length(aggregate_type) BETWEEN 1 AND 128 THEN aggregate_type ELSE NULL END,
 CASE WHEN octet_length(aggregate_id) BETWEEN 1 AND 190 THEN aggregate_id ELSE NULL END FROM public.outbox_event
 WHERE NOT dispatched AND NOT dead`
const aggregateFirst = aggregateHeadColumns + ` ORDER BY aggregate_type,aggregate_id,id LIMIT 1`
const aggregateSuccessor = aggregateHeadColumns + ` AND (aggregate_type,aggregate_id)>($1,$2) ORDER BY aggregate_type,aggregate_id,id LIMIT 1`
const aggregateLoad = `SELECT id,
 CASE WHEN octet_length(event_id) BETWEEN 1 AND 128 THEN event_id ELSE NULL END,
 CASE WHEN octet_length(aggregate_type) BETWEEN 1 AND 128 THEN aggregate_type ELSE NULL END,
 CASE WHEN octet_length(aggregate_id) BETWEEN 1 AND 190 THEN aggregate_id ELSE NULL END,
 CASE WHEN octet_length(event_type) BETWEEN 1 AND 128 THEN event_type ELSE NULL END,
 CASE WHEN octet_length(payload)<=$3 THEN payload ELSE NULL END,octet_length(payload),
 CASE WHEN octet_length(traceparent) BETWEEN 1 AND 64 THEN traceparent ELSE NULL END,traceparent IS NOT NULL,
 CASE WHEN octet_length(tenant) BETWEEN 1 AND 256 THEN tenant ELSE NULL END,
 CASE WHEN octet_length(channel)<=64 THEN channel ELSE NULL END
 FROM public.outbox_event e WHERE id=$1 AND event_id=$2 AND NOT dispatched AND NOT dead
 AND NOT EXISTS(SELECT 1 FROM public.outbox_event earlier WHERE earlier.aggregate_type=e.aggregate_type
 AND earlier.aggregate_id=e.aggregate_id AND earlier.id<e.id AND NOT earlier.dispatched AND NOT earlier.dead)
 FOR UPDATE NOWAIT`

type aggregateHead struct {
	key     aggregateKey
	id      int64
	eventID string
}

// boundAggregateTransaction 业务作用：收紧原事务语句至两秒、锁至250毫秒，保留宿主更严格设置和整轮剩余预算。
// 参数说明：
// - ctx：整轮原期限传入的事务context。
// - conn：原来源的当前事务连接。
// 返回：本地设置确认才继续，配置随本事务结束解除，不改变物理会话长期设置。
func boundAggregateTransaction(ctx context.Context, conn natx.DBTX) error {
	remaining := int64(2000)
	if deadline, ok := ctx.Deadline(); ok {
		left := time.Until(deadline)
		if left <= 0 {
			return context.DeadlineExceeded
		}
		if left < 2*time.Second {
			remaining = left.Milliseconds()
			if left%time.Millisecond != 0 {
				remaining++
			}
		}
	}
	_, err := conn.ExecContext(ctx, `SELECT set_config('lock_timeout',LEAST(NULLIF((EXTRACT(EPOCH FROM current_setting('lock_timeout')::interval)*1000)::BIGINT,0),$1::BIGINT)::TEXT||'ms',true),
 set_config('statement_timeout',LEAST(NULLIF((EXTRACT(EPOCH FROM current_setting('statement_timeout')::interval)*1000)::BIGINT,0),$2::BIGINT)::TEXT||'ms',true)`, strconv.FormatInt(min(remaining, 250), 10), strconv.FormatInt(remaining, 10))
	return err
}

// validAggregateText 业务作用：在保存游标或身份前限制数据库交付的字节，拒绝截断标记和跨语言无效文本。
// 参数说明：
// - value：数据库已限幅的可空字段。
// - limit：对应元数据最大字节数。
// 返回：非空合法UTF-8、无NUL且未超限才true，不规范化业务身份。
func validAggregateText(value sql.NullString, limit int) bool {
	return value.Valid && value.String != "" && len(value.String) <= limit && utf8.ValidString(value.String) && !strings.ContainsRune(value.String, 0)
}

// nextAggregate 业务作用：在原owner锁内复验访问路径并寻找当前待投集合后继，到末尾只回绕一次。
// 参数说明：
// - ctx：原轮次期限。
// - claim：已确认的global权威。
// - after：上轮明确完成的本地位置，空类型从起点开始。
// 返回：COMMIT确认后的一个有界头身份；未知提交不交付位置，不扫描或缓存全部聚合根。
func (s *dispatchState) nextAggregate(ctx context.Context, claim dispatchClaim, after aggregateKey) (aggregateHead, bool, error) {
	var head aggregateHead
	found := false
	err := s.run(ctx, func(txCtx context.Context, conn natx.DBTX) error {
		// 候选身份同样受原权威约束，第一次取得租约不能替代当前复验。
		if err := ensureOwner(txCtx, conn, claim); err != nil {
			return err
		}
		var indexed bool
		if err := conn.QueryRowContext(txCtx, aggregateIndexReady).Scan(&indexed); err != nil {
			return err
		}
		if !indexed {
			// 缺少精确索引不能退化成无界队列排序，结构迁移须先由宿主明确完成。
			return ErrSchema
		}
		read := func(query string, args ...any) error {
			var eventID, aggregateType, aggregateID sql.NullString
			err := conn.QueryRowContext(txCtx, query, args...).Scan(&head.id, &eventID, &aggregateType, &aggregateID)
			if err != nil {
				return err
			}
			if head.id <= 0 || !validAggregateText(eventID, 128) || !validAggregateText(aggregateType, 128) || !validAggregateText(aggregateID, 190) {
				return ErrDispatchCorrupt
			}
			head.eventID = eventID.String
			head.key = aggregateKey{
				typeName: aggregateType.String,
				id:       aggregateID.String,
			}
			return nil
		}
		cause := sql.ErrNoRows
		if after.typeName != "" {
			cause = read(aggregateSuccessor, after.typeName, after.id)
			if cause == nil && (head.key.typeName < after.typeName || head.key.typeName == after.typeName && head.key.id <= after.id) {
				return ErrDispatchCorrupt
			}
		}
		if cause == sql.ErrNoRows {
			cause = read(aggregateFirst)
		}
		if cause == sql.ErrNoRows {
			return nil
		}
		if cause != nil {
			return cause
		}
		found = true
		return nil
	})
	if err != nil {
		return aggregateHead{}, false, err
	}
	return head, found, nil
}

// loadAggregate 业务作用：复验原owner后只读取精确头行，NOWAIT拒绝头锁且不越过同根后继。
// 参数说明：
// - ctx：原轮次剩余预算。
// - claim：已确认的原global权威。
// - head：前一短事务已确认的精确有界身份。
// 返回：明确提交的独立事件、消失候选或明确暂缓；SQL、回滚或提交未确认不推进游标。
func (s *dispatchState) loadAggregate(ctx context.Context, claim dispatchClaim, head aggregateHead) (dispatchRow, bool, error, error) {
	var row dispatchRow
	ready := false
	var deferred, selectedError error
	err := s.run(ctx, func(txCtx context.Context, conn natx.DBTX) error {
		// 身份和正文分属两个短事务，第二次读取必须重新锁定并复验原权威。
		if err := ensureOwner(txCtx, conn, claim); err != nil {
			return err
		}
		var eventID, aggregateType, aggregateID, eventType, trace, tenant, channel sql.NullString
		var bodyBytes int64
		var tracePresent bool
		selectedError = conn.QueryRowContext(txCtx, aggregateLoad, head.id, head.eventID, s.payloadLimit).Scan(&row.id, &eventID, &aggregateType, &aggregateID, &eventType, &row.event.Payload, &bodyBytes, &trace, &tracePresent, &tenant, &channel)
		if selectedError == sql.ErrNoRows {
			return nil
		}
		if selectedError != nil {
			return selectedError
		}
		if row.id != head.id || !validAggregateText(eventID, 128) || eventID.String != head.eventID || !validAggregateText(aggregateType, 128) || !validAggregateText(aggregateID, 190) || aggregateType.String != head.key.typeName || aggregateID.String != head.key.id || !validAggregateText(eventType, 128) || !validAggregateText(tenant, 256) || !channel.Valid || channel.String != "global" || trace.Valid != tracePresent || tracePresent && !validAggregateText(trace, 64) || bodyBytes < 0 {
			// 身份或归属漂移后旧排序位置不再证明头事件，不能继续外部副作用。
			return ErrDispatchCorrupt
		}
		row.event = naoutbox_core.OutboxEvent{
			EventID:       eventID.String,
			AggregateType: aggregateType.String,
			AggregateID:   aggregateID.String,
			EventType:     eventType.String,
			Payload:       row.event.Payload,
			Tenant:        tenant.String,
		}
		if tracePresent {
			row.event.Traceparent = &trace.String
		}
		if bodyBytes > int64(s.payloadLimit) {
			// 超限正文已在SQL中置NULL，保留该根原头行，让其它根在后续轮次取得机会。
			if len(row.event.Payload) != 0 {
				return ErrDispatchCorrupt
			}
			deferred = ErrAggregateBudget
		} else if bodyBytes != int64(len(row.event.Payload)) {
			return ErrDispatchCorrupt
		}
		if naoutbox_core.ValidateEvent(row.event, s.payloadLimit) != nil {
			return ErrDispatchCorrupt
		}
		size := int64(128 + len(eventID.String) + len(aggregateType.String) + len(aggregateID.String) + len(eventType.String) + len(row.event.Payload) + len(tenant.String) + len(trace.String))
		if size > s.byteLimit {
			deferred = ErrAggregateBudget
		}
		ready = deferred == nil
		return nil
	})
	if err != nil {
		// 只有原头SELECT的55P03且物理回滚明确确认才可作为正常暂缓；回滚或清理失败仍保留未知责任。
		var transaction *natx.RunError
		var state retentionSQLState
		if selectedError != nil && retentionPersistenceFailure(s.identity.Driver, err).outcome == 2 && errors.As(selectedError, &state) && state.SQLState() == "55P03" && errors.As(err, &transaction) && transaction.Kind == natx.BusinessRollback && transaction.CommitOutcome == natx.CommitNotAttempted && transaction.RollbackError == nil {
			return dispatchRow{}, false, ErrAggregateHeadLocked, nil
		}
		return dispatchRow{}, false, nil, err
	}
	return row, ready, deferred, nil
}
