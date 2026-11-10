package naoutbox_pgsql

import (
	"context"
	"database/sql"

	"nasa/naoutbox-core"
	"nasa/natx"
)

const pollDispatch = `SELECT id,
 CASE WHEN octet_length(event_id) BETWEEN 1 AND 128 THEN event_id ELSE NULL END,
 CASE WHEN octet_length(aggregate_type) BETWEEN 1 AND 128 THEN aggregate_type ELSE NULL END,
 CASE WHEN octet_length(aggregate_id) BETWEEN 1 AND 190 THEN aggregate_id ELSE NULL END,
 CASE WHEN octet_length(event_type) BETWEEN 1 AND 128 THEN event_type ELSE NULL END,
 CASE WHEN octet_length(payload)<=$1 THEN payload ELSE NULL END,octet_length(payload),
 CASE WHEN octet_length(traceparent) BETWEEN 1 AND 64 THEN traceparent ELSE NULL END,traceparent IS NOT NULL,
 CASE WHEN octet_length(tenant) BETWEEN 1 AND 256 THEN tenant ELSE NULL END
 FROM public.outbox_event WHERE NOT dispatched AND NOT dead ORDER BY id ASC LIMIT $2 FOR UPDATE`

const markDispatched = `UPDATE public.outbox_event SET dispatched=TRUE,dispatched_at_ms=FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT
 WHERE id=$1 AND event_id=$2 AND channel=$3 AND NOT dispatched AND NOT dead`
const markQuotaDispatched = markDispatched + ` AND tenant=$4`

type dispatchRow struct {
	id    int64
	event naoutbox_core.OutboxEvent
}

// validateDispatchMode 业务作用：每轮接流前复验原冻结记账集合与初始化，未分片协议另拒绝lane记录。
// 参数说明：
// - ctx：原控制事务预算。
// - conn：本次固定来源事务连接。
// - lane：已由冻结声明选择的独立lane协议。
// - quotas：原冻结配额策略，nil或空声明不参与记账。
// 返回：当前协议及初始化兼容时nil，空声明拒绝已有账本；不更改记录。
func validateDispatchMode(ctx context.Context, conn natx.DBTX, lane bool, quotas *tenantQuotaPolicy) error {
	var incompatible bool
	if !lane {
		if err := conn.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM public.outbox_event WHERE channel<>'global' LIMIT 1)`).Scan(&incompatible); err != nil {
			return err
		}
		if incompatible {
			// lane使用不同owner主键，缺乏共同权威时不能领取global候选。
			return ErrMode
		}
	}
	if quotas != nil && len(quotas.keys) != 0 {
		rows, err := conn.QueryContext(ctx, readQuotaRows)
		if err != nil {
			return err
		}
		return closeRows(rows, validateQuotaRows(rows, quotas, true))
	}
	var quota sql.NullString
	if err := conn.QueryRowContext(ctx, `SELECT to_regclass('public.outbox_tenant_quota')::TEXT`).Scan(&quota); err != nil {
		return err
	}
	if quota.Valid {
		if err := conn.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM public.outbox_tenant_quota LIMIT 1)`).Scan(&incompatible); err != nil {
			return err
		}
		if incompatible {
			// 空声明不释放租户名额，发现账本必须先拒绝，避免离流事实和在飞额度分离。
			return ErrMode
		}
	}
	return nil
}

// poll 业务作用：在原owner行锁保护的短事务读取有界候选，整批解码与事务提交确认后才交给发布端。
// 参数说明：
// - ctx：原轮次期限。
// - claim：本轮原owner和token。
// - limit：已校验的最大候选行数。
// 返回：字节预算内升序前缀；头行锁等待、损坏、关闭或提交失败拒绝，不跳过头部改变顺序。
func (s *dispatchState) poll(ctx context.Context, claim dispatchClaim, limit int) ([]dispatchRow, error) {
	if claim.channel != s.channel {
		// 候选域必须与原已确认的权威一致，不能用另一lane的token领取本lane。
		return nil, ErrDispatchAuthority
	}
	pending := make([]dispatchRow, 0, limit)
	err := s.run(ctx, func(txCtx context.Context, conn natx.DBTX) error {
		// owner锁覆盖读取与本事务提交，接管者不能在候选复验后插入新的权威。
		if err := ensureOwner(txCtx, conn, claim); err != nil {
			return err
		}
		statement := pollDispatch
		args := []any{
			s.payloadLimit,
			limit,
		}
		if s.channel != "" {
			statement = pollChannelDispatch
			args = append(args, s.channel)
		}
		rows, err := conn.QueryContext(txCtx, statement, args...)
		if err != nil {
			return err
		}
		defer func() {
			// 解码异常同样必须先关闭流，避免事务回滚等待仍被本次读取持有的连接借用。
			_ = rows.Close()
		}()
		var used, previous int64
		for rows.Next() {
			row, size, err := readDispatchRow(rows, s.payloadLimit)
			if err != nil {
				return closeRows(rows, err)
			}
			if row.id <= previous {
				return closeRows(rows, ErrDispatchCorrupt)
			}
			if s.channel != "" {
				// 整批路由归属必须先于首次发布确认，拒绝其它声明写入的错lane事件而不移动旧行。
				if s.routing == nil {
					return closeRows(rows, ErrMode)
				}
				expected, err := s.routing.routes.Resolve(row.event.AggregateType)
				if err != nil || expected != s.channel {
					return closeRows(rows, ErrMode)
				}
			}
			previous = row.id
			if size > s.byteLimit-used {
				if len(pending) == 0 {
					return closeRows(rows, ErrDispatchBudget)
				}
				break
			}
			used += size
			pending = append(pending, row)
		}
		return closeRows(rows, rows.Err())
	})
	if err != nil {
		return nil, err
	}
	return pending, nil
}

// readDispatchRow 业务作用：解码数据库已限幅的元数据与正文，不把超限持久值送给下游。
// 参数说明：
// - rows：当前候选结果流。
// - payloadLimit：构造时固定的正文上限。
// 返回：合法事件及同核心口径逻辑字节数；字段、可选trace存在性或长度不符拒绝。
func readDispatchRow(rows *sql.Rows, payloadLimit int) (dispatchRow, int64, error) {
	var row dispatchRow
	var id, aggregateType, aggregateID, eventType, trace, tenant sql.NullString
	var bodyBytes int64
	var tracePresent bool
	if err := rows.Scan(&row.id, &id, &aggregateType, &aggregateID, &eventType, &row.event.Payload, &bodyBytes, &trace, &tracePresent, &tenant); err != nil {
		return row, 0, err
	}
	if row.id <= 0 || !id.Valid || !aggregateType.Valid || !aggregateID.Valid || !eventType.Valid || !tenant.Valid || trace.Valid != tracePresent || bodyBytes < 0 || bodyBytes > int64(payloadLimit) || int64(len(row.event.Payload)) != bodyBytes {
		return row, 0, ErrDispatchCorrupt
	}
	row.event.EventID = id.String
	row.event.AggregateType = aggregateType.String
	row.event.AggregateID = aggregateID.String
	row.event.EventType = eventType.String
	row.event.Tenant = tenant.String
	if trace.Valid {
		row.event.Traceparent = &trace.String
	}
	if naoutbox_core.ValidateEvent(row.event, payloadLimit) != nil {
		return row, 0, ErrDispatchCorrupt
	}
	size := int64(128 + len(id.String) + len(aggregateType.String) + len(aggregateID.String) + len(eventType.String) + len(row.event.Payload) + len(tenant.String) + len(trace.String))
	return row, size, nil
}

// acknowledge 业务作用：在原owner行锁和同一事务中确认完整成功前缀，任何漂移使整批结果写回滚。
// 参数说明：
// - ctx：原轮次剩余预算。
// - claim：本轮原owner与token。
// - rows：已经得到下游接纳的精确有序前缀。
// 返回：全部更新且COMMIT确认时nil；失权、零回执或提交未知均保留未确认分类，不逐行部分提交。
func (s *dispatchState) acknowledge(ctx context.Context, claim dispatchClaim, rows []dispatchRow) error {
	if claim.channel != s.channel {
		// 确认不得跨协议借用权威，否则同一事件可能被两个顺序域独立确认。
		return ErrDispatchAuthority
	}
	_, channel := dispatchAuthority(s.channel)
	return s.run(ctx, func(txCtx context.Context, conn natx.DBTX) error {
		// 先锁定并复验权威再更改事件，接管必须等本事务完成，不能在复验与结果写之间越过fencing。
		if err := ensureOwner(txCtx, conn, claim); err != nil {
			return err
		}
		for _, row := range rows {
			statement := markDispatched
			args := []any{
				row.id,
				row.event.EventID,
				channel,
			}
			if s.quotas != nil && len(s.quotas.keys) != 0 {
				// 账本锁先于事件变更，与对账共享锁顺序；后续任一事件失败会回滚整个前缀及全部名额。
				if err := releaseQuota(txCtx, conn, row.event.Tenant, s.quotas); err != nil {
					return err
				}
				statement = markQuotaDispatched
				args = append(args, row.event.Tenant)
			}
			result, err := conn.ExecContext(txCtx, statement, args...)
			if err != nil {
				return err
			}
			count, err := result.RowsAffected()
			if err != nil {
				return err
			}
			if count != 1 {
				return ErrDispatchAck
			}
		}
		return nil
	})
}
