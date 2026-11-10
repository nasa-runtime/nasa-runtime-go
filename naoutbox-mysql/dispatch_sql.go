package naoutbox_mysql

import (
	"context"
	"database/sql"

	"nasa/naoutbox-core"
	"nasa/natx"
)

const pollDispatch = `SELECT id,event_id,aggregate_type,aggregate_id,event_type,
 IF(OCTET_LENGTH(payload)<=?,payload,NULL),OCTET_LENGTH(payload),traceparent,tenant
 FROM outbox_event WHERE dispatched=0 AND dead=0 ORDER BY id ASC LIMIT ?`

const markDispatched = `UPDATE outbox_event SET dispatched=1,dispatched_at=CURRENT_TIMESTAMP
 WHERE dispatched=0 AND dead=0 AND id=? AND BINARY event_id=BINARY ? AND BINARY channel=BINARY 'global'
 AND IS_USED_LOCK(SHA2(CONCAT('nasa-outbox:',DATABASE()),256))=CONNECTION_ID()`

type dispatchRow struct {
	id    int64
	event naoutbox_core.OutboxEvent
}

type dispatchPublisher struct {
	session    *natx.Session
	publisher  naoutbox_core.OutboxPublisher
	backendErr error
	channel    string
}

// validateDispatchSessionMode 业务作用：发布前复验原连接字符集、自动提交与无配额模式，未分片入口另拒绝lane事实。
// 参数说明：
// - session：本轮唯一原生会话。
// - lane：已由冻结声明选择的独立lane协议。
// 返回：连接与模式兼容时nil；不修改配置或账本，失败不开放发布。
func validateDispatchSessionMode(session *natx.Session, lane bool) error {
	var client, connection, results string
	var autocommit int
	if err := session.Scan(`SELECT @@character_set_client,@@character_set_connection,@@character_set_results,@@autocommit`, nil, &client, &connection, &results, &autocommit); err != nil {
		return err
	}
	if client != "utf8mb4" || connection != "utf8mb4" || results != "utf8mb4" || autocommit != 1 {
		return ErrSchema
	}
	var incompatible bool
	if !lane {
		if err := session.Scan(`SELECT EXISTS(SELECT 1 FROM outbox_event WHERE BINARY channel<>BINARY 'global' LIMIT 1)`, nil, &incompatible); err != nil {
			return err
		}
		if incompatible {
			// 不同lane拥有不同锁域，混用全局锁会失去共同顺序权威，必须在任何发布前拒绝。
			return ErrMode
		}
	}
	var quotaTables int
	if err := session.Scan(`SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='outbox_tenant_quota'`, nil, &quotaTables); err != nil {
		return err
	}
	if quotaTables > 0 {
		if err := session.Scan(`SELECT EXISTS(SELECT 1 FROM outbox_tenant_quota LIMIT 1)`, nil, &incompatible); err != nil {
			return err
		}
		if incompatible {
			// 当前确认不释放配额，发现账本即拒绝，不能让已投递事实和在飞账本分离。
			return ErrMode
		}
	}
	return nil
}

// checkDispatchAuthority 业务作用：每次外部发布和持久确认前复验原物理连接仍持有共享锁。
// 参数说明：
// - session：取得GET_LOCK的同一会话。
// 返回：当前连接仍拥有原数据库锁时nil；证据缺失或SQL失败拒绝，不改用新连接获取权威。
func checkDispatchAuthority(session *natx.Session) error {
	return checkDispatchAuthorityMode(session, "")
}

// checkDispatchAuthorityMode 业务作用：按原协议复验同一物理会话的锁权威，禁止跨lane或退回未分片锁。
// 参数说明：
// - session：取得GET_LOCK的同一会话。
// - channel：空串表示未分片锁，其余为冻结lane名称。
// 返回：原锁当前仍归本会话时nil；缺失、失权或SQL失败立即拒绝后续动作。
func checkDispatchAuthorityMode(session *natx.Session, channel string) error {
	var owned sql.NullBool
	statement := `SELECT IS_USED_LOCK(SHA2(CONCAT('nasa-outbox:',DATABASE()),256))=CONNECTION_ID()`
	var args []any
	if channel != "" {
		statement = checkChannelDispatch
		args = []any{channel}
	}
	if err := session.Scan(statement, args, &owned); err != nil {
		return err
	}
	if !owned.Valid || !owned.Bool {
		return ErrDispatchAuthority
	}
	return nil
}

// poll 业务作用：在持锁连接读取有限有序候选，正文先在数据库限幅，整批验证后才允许外部发布。
// 参数说明：
// - session：当前持锁物理会话。
// - limit：已校验的本轮最大行数。
// 返回：字节预算内的id升序前缀；头行过大、持久字段非法或流关闭失败拒绝，不跳过头行。
func (s *dispatchState) poll(session *natx.Session, limit int) ([]dispatchRow, error) {
	pending := make([]dispatchRow, 0, limit)
	var used, previous int64
	statement := pollDispatch
	args := []any{
		s.payloadLimit,
		limit,
	}
	if s.channel != "" {
		statement = pollChannelDispatch
		args = []any{s.payloadLimit, s.channel, limit}
	}
	err := session.Query(statement, args, func(rows *sql.Rows) error {
		for rows.Next() {
			var row dispatchRow
			var payloadBytes int64
			var trace sql.NullString
			if err := rows.Scan(&row.id, &row.event.EventID, &row.event.AggregateType, &row.event.AggregateID, &row.event.EventType, &row.event.Payload, &payloadBytes, &trace, &row.event.Tenant); err != nil {
				return err
			}
			if trace.Valid {
				row.event.Traceparent = &trace.String
			}
			if row.id <= previous || payloadBytes < 0 || payloadBytes > int64(s.payloadLimit) || int64(len(row.event.Payload)) != payloadBytes || !canonicalUUID(row.event.EventID) || naoutbox_core.ValidateEvent(row.event, s.payloadLimit) != nil {
				return ErrDispatchCorrupt
			}
			if s.channel != "" {
				// 表中出现另一个声明写入的错lane行时整批拒绝，不能已发布前缀后才发现顺序域冲突。
				if s.routing == nil {
					return ErrMode
				}
				expected, err := s.routing.routes.Resolve(row.event.AggregateType)
				if err != nil || expected != s.channel {
					return ErrMode
				}
			}
			previous = row.id
			size := int64(128 + len(row.event.EventID) + len(row.event.AggregateType) + len(row.event.AggregateID) + len(row.event.EventType) + len(row.event.Payload) + len(row.event.Tenant))
			if trace.Valid {
				size += int64(len(trace.String))
			}
			if size > s.byteLimit-used {
				if len(pending) == 0 {
					return ErrDispatchBudget
				}
				break
			}
			used += size
			pending = append(pending, row)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return pending, nil
}

// Publish 业务作用：把原锁复验放在外部接纳之前，阻止失权后继续发布后缀。
// 参数说明：
// - ctx：原会话期限，由核心逐条传递。
// - event：已复制并验证的持久事件，不从正文重新推导租户归因。
// 返回：原下游结果；权威缺失保留后端证据并交付Transient，不能将未知结果标为已接纳。
func (p *dispatchPublisher) Publish(ctx context.Context, event naoutbox_core.OutboxEvent) error {
	if err := checkDispatchAuthorityMode(p.session, p.channel); err != nil {
		p.backendErr = err
		return naoutbox_core.NewTransientPublishError(err)
	}
	if err := ctx.Err(); err != nil {
		return naoutbox_core.NewTransientPublishError(err)
	}
	return p.publisher.Publish(ctx, event)
}
