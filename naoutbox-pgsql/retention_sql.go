package naoutbox_pgsql

import (
	"bytes"
	"context"
	"database/sql"
	"errors"

	"nasa/naoutbox-core"
	"nasa/natx"
)

const retentionColumns = `id,
 CASE WHEN octet_length(event_id)<=128 THEN event_id ELSE NULL END,
 CASE WHEN octet_length(aggregate_type)<=128 THEN aggregate_type ELSE NULL END,
 CASE WHEN octet_length(aggregate_id)<=190 THEN aggregate_id ELSE NULL END,
 CASE WHEN octet_length(event_type)<=128 THEN event_type ELSE NULL END,
 CASE WHEN octet_length(payload)<=$1 THEN payload ELSE NULL END,octet_length(payload),
 CASE WHEN traceparent IS NULL OR octet_length(traceparent)<=64 THEN traceparent ELSE NULL END,traceparent IS NOT NULL,
 CASE WHEN octet_length(tenant)<=256 THEN tenant ELSE NULL END,
 CASE WHEN octet_length(channel)<=64 THEN channel ELSE NULL END,dead,
 CASE WHEN dead THEN dead_at_ms ELSE dispatched_at_ms END AS lifecycle_at_ms`

const retentionEligibility = `(($2::BIGINT>=0 AND dispatched AND NOT dead AND dispatched_at_ms IS NOT NULL AND dispatched_at_ms<=$2)
 OR ($3::BIGINT>=0 AND dead AND NOT dispatched AND dead_at_ms IS NOT NULL AND dead_at_ms<=$3))`

type retentionCandidate struct {
	id        int64
	event     naoutbox_core.OutboxEvent
	channel   string
	dead      bool
	lifecycle int64
}

// scanRetentionCandidate 业务作用：在移交归档前核对数据库已限幅的完整元数据、正文、通道与终态时钟。
// 参数说明：
// - scan：当前行同步Scan，不保留原结果流。
// - payloadLimit：本角色固定的正文上限。
// 返回：合法独立行及逻辑字节数；任何NULL截断标记或非法持久内容均无清理资格。
func scanRetentionCandidate(scan func(...any) error, payloadLimit int) (retentionCandidate, int64, error) {
	var row retentionCandidate
	var id, aggregateType, aggregateID, eventType, trace, tenant, channel sql.NullString
	var payloadBytes int64
	var tracePresent bool
	if err := scan(&row.id, &id, &aggregateType, &aggregateID, &eventType, &row.event.Payload, &payloadBytes, &trace, &tracePresent, &tenant, &channel, &row.dead, &row.lifecycle); err != nil {
		return row, 0, err
	}
	// 限幅后的NULL或矛盾长度、归因及时刻都是拒绝证据，不能把缺少事实解释成可安全清理的空值。
	if row.id <= 0 || !id.Valid || !aggregateType.Valid || !aggregateID.Valid || !eventType.Valid || !tenant.Valid || !channel.Valid || trace.Valid != tracePresent || payloadBytes < 0 || payloadBytes > int64(payloadLimit) || payloadBytes != int64(len(row.event.Payload)) || row.lifecycle < 0 {
		return row, 0, ErrDispatchCorrupt
	}
	row.event.EventID = id.String
	row.event.AggregateType = aggregateType.String
	row.event.AggregateID = aggregateID.String
	row.event.EventType = eventType.String
	row.event.Tenant = tenant.String
	row.channel = channel.String
	if tracePresent {
		row.event.Traceparent = &trace.String
	}
	if naoutbox_core.ValidateEvent(row.event, payloadLimit) != nil || !naoutbox_core.ValidChannelName(row.channel) {
		return row, 0, ErrDispatchCorrupt
	}
	size := int64(128 + len(id.String) + len(aggregateType.String) + len(aggregateID.String) + len(eventType.String) + len(row.event.Payload) + len(tenant.String) + len(trace.String) + len(channel.String))
	return row, size, nil
}

// oldest 业务作用：在原owner行锁下按真实生命周期最小值观察最老候选，不从主键或单一通道顺序推断年龄。
// 参数说明：
// - ctx：本轮原预算。
// - claim：已确认的retention权威。
// - dispatchedBefore：已投递截止，负数禁用该类候选。
// - deadBefore：死信截止，负数禁用该类候选。
// 返回：短事务提交确认后交付可空最早时刻；失权或提交未知不发布观察值。
func (s *retentionState) oldest(ctx context.Context, claim retentionClaim, dispatchedBefore, deadBefore int64) (sql.NullInt64, error) {
	var oldest sql.NullInt64
	err := s.run(ctx, func(txCtx context.Context, conn natx.DBTX) error {
		// 年龄读数会驱动治理决策，必须与原权威在同一锁定事务内确认后才能交付。
		if err := ensureRetentionOwner(txCtx, conn, claim); err != nil {
			return err
		}
		return conn.QueryRowContext(txCtx, `SELECT MIN(lifecycle_at_ms) FROM (
 SELECT dispatched_at_ms AS lifecycle_at_ms FROM public.outbox_event WHERE $1::BIGINT>=0 AND dispatched AND NOT dead AND dispatched_at_ms IS NOT NULL AND dispatched_at_ms<=$1
 UNION ALL SELECT dead_at_ms FROM public.outbox_event WHERE $2::BIGINT>=0 AND dead AND NOT dispatched AND dead_at_ms IS NOT NULL AND dead_at_ms<=$2) candidates`, dispatchedBefore, deadBefore).Scan(&oldest)
	})
	if err != nil {
		return sql.NullInt64{}, err
	}
	return oldest, nil
}

// candidates 业务作用：在fencing短事务中领取按生命周期与id排序的有限终态前缀，归档前释放全部行锁。
// 参数说明：
// - ctx：本轮原预算。
// - claim：原retention权威。
// - dispatchedBefore：已投递固定截止。
// - deadBefore：死信固定截止，负数禁用。
// - limit：已验证的1至10000行上限。
// 返回：整批预检且COMMIT确认后的有界快照；被锁终态可留给后续轮次，头行超字节不跳过。
func (s *retentionState) candidates(ctx context.Context, claim retentionClaim, dispatchedBefore, deadBefore int64, limit int) ([]retentionCandidate, error) {
	items := make([]retentionCandidate, 0, limit)
	err := s.run(ctx, func(txCtx context.Context, conn natx.DBTX) error {
		// owner锁覆盖领取及短事务提交，接管不能穿过原候选复验；归档不占用这些行锁。
		if err := ensureRetentionOwner(txCtx, conn, claim); err != nil {
			return err
		}
		rows, err := conn.QueryContext(txCtx, `SELECT `+retentionColumns+` FROM public.outbox_event WHERE `+retentionEligibility+` ORDER BY lifecycle_at_ms ASC,id ASC LIMIT $4 FOR UPDATE SKIP LOCKED`, s.payloadLimit, dispatchedBefore, deadBefore, limit)
		if err != nil {
			return err
		}
		defer func() {
			_ = rows.Close()
		}()
		var used, previousLife, previousID int64
		seen := make(map[int64]struct{}, limit)
		for rows.Next() {
			row, size, err := scanRetentionCandidate(rows.Scan, s.payloadLimit)
			if err != nil {
				return closeRows(rows, err)
			}
			expected, err := s.routing.routes.Resolve(row.event.AggregateType)
			if err != nil || expected != row.channel {
				return closeRows(rows, ErrMode)
			}
			_, duplicate := seen[row.id]
			if duplicate || len(items) >= limit || len(items) > 0 && (row.lifecycle < previousLife || row.lifecycle == previousLife && row.id <= previousID) {
				return closeRows(rows, ErrDispatchCorrupt)
			}
			if size > s.byteLimit-used {
				if len(items) == 0 {
					return closeRows(rows, ErrDispatchBudget)
				}
				break
			}
			used += size
			previousLife, previousID = row.lifecycle, row.id
			seen[row.id] = struct{}{}
			items = append(items, row)
		}
		return closeRows(rows, rows.Err())
	})
	if err != nil {
		return nil, err
	}
	return items, nil
}

// sameRetentionCandidate 业务作用：把归档快照绑定到锁定的当前事件及生命周期，禁止凭旧归档删除新内容。
// 参数说明：
// - before：原有界候选。
// - current：删除事务中的当前锁定行。
// 返回：全部身份、归因、正文、通道、终态类别与时刻完全一致才true。
func sameRetentionCandidate(before, current retentionCandidate) bool {
	a, b := before.event, current.event
	if before.id != current.id || before.channel != current.channel || before.dead != current.dead || before.lifecycle != current.lifecycle || a.EventID != b.EventID || a.AggregateType != b.AggregateType || a.AggregateID != b.AggregateID || a.EventType != b.EventType || a.Tenant != b.Tenant || !bytes.Equal(a.Payload, b.Payload) || (a.Traceparent == nil) != (b.Traceparent == nil) {
		return false
	}
	return a.Traceparent == nil || *a.Traceparent == *b.Traceparent
}

// deleteBatch 业务作用：在原owner锁下复验完整候选，死信处置与对应删除同事务提交，任何漂移撤销整批。
// 参数说明：
// - ctx：本轮固定期限。
// - claim：已确认原权威。
// - items：全部通过必要归档的有界候选。
// - dispatchedBefore：已投递原截止。
// - deadBefore：死信原截止。
// - nowMS：本轮统一时钟，用于持久处置时刻。
// 返回：COMMIT确认才交付两类精确删除数；Unknown、失权、收据或批准冲突均不计本批。
func (s *retentionState) deleteBatch(ctx context.Context, claim retentionClaim, items []retentionCandidate, dispatchedBefore, deadBefore, nowMS int64) (int, int, error) {
	dispatched, dead := 0, 0
	err := s.run(ctx, func(txCtx context.Context, conn natx.DBTX) error {
		// 原owner行锁持有到整个处置与删除事务提交，新权威不能穿过不可逆动作窗口。
		if err := ensureRetentionOwner(txCtx, conn, claim); err != nil {
			return err
		}
		for _, before := range items {
			current, _, err := scanRetentionCandidate(func(destinations ...any) error {
				return conn.QueryRowContext(txCtx, `SELECT `+retentionColumns+` FROM public.outbox_event WHERE id=$4 AND `+retentionEligibility+` FOR UPDATE`, s.payloadLimit, dispatchedBefore, deadBefore, before.id).Scan(destinations...)
			}, s.payloadLimit)
			// 归档期间行锁已经释放，缺行、终态时刻或完整内容变化都必须整批回滚，不能产生无对应源行的处置事实。
			if err != nil {
				return errors.Join(ErrRetentionChanged, err)
			}
			if !sameRetentionCandidate(before, current) {
				return ErrRetentionChanged
			}
		}
		for _, row := range items {
			if row.dead {
				approval, enabled, err := s.policy.DeadApproval()
				if err != nil || !enabled {
					return ErrInvalid
				}
				if _, err := conn.ExecContext(txCtx, `INSERT INTO public.outbox_dead_disposal(event_id,approval,receipt_event_id,disposed_at_ms) VALUES($1,$2,$1,$3) ON CONFLICT(event_id) DO NOTHING`, row.event.EventID, approval, nowMS); err != nil {
					return err
				}
				var storedApproval, receipt sql.NullString
				if err := conn.QueryRowContext(txCtx, `SELECT CASE WHEN octet_length(approval)<=128 THEN approval ELSE NULL END,CASE WHEN octet_length(receipt_event_id)<=128 THEN receipt_event_id ELSE NULL END FROM public.outbox_dead_disposal WHERE event_id=$1 FOR UPDATE`, row.event.EventID).Scan(&storedApproval, &receipt); err != nil {
					return err
				}
				if !storedApproval.Valid || !receipt.Valid || storedApproval.String != approval || receipt.String != row.event.EventID {
					return ErrRetentionChanged
				}
			}
			guard := `dispatched AND NOT dead AND dispatched_at_ms=$3 AND dispatched_at_ms<=$4`
			cutoff := dispatchedBefore
			if row.dead {
				guard = `dead AND NOT dispatched AND dead_at_ms=$3 AND dead_at_ms<=$4`
				cutoff = deadBefore
			}
			// 每条最终动作再次携带原token与数据库时钟门禁；owner行锁保证新权威只能在本事务收束后推进。
			result, err := conn.ExecContext(txCtx, `DELETE FROM public.outbox_event WHERE id=$1 AND event_id=$2 AND `+guard+` AND EXISTS(SELECT 1 FROM public.outbox_dispatch_owner WHERE owner_role='retention' AND lane='global' AND owner_id=$5 AND fencing_token=$6 AND lease_until_ms>=FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT)`, row.id, row.event.EventID, row.lifecycle, cutoff, claim.id, claim.token)
			if err != nil {
				return err
			}
			count, err := result.RowsAffected()
			if err != nil {
				return err
			}
			if count != 1 {
				return ErrRetentionChanged
			}
			if row.dead {
				dead++
			} else {
				dispatched++
			}
		}
		return nil
	})
	if err != nil {
		return 0, 0, err
	}
	return dispatched, dead, nil
}
