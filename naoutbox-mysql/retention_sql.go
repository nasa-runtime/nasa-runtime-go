package naoutbox_mysql

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"strings"

	"nasa/naoutbox-core"
	"nasa/natx"
)

const claimRetention = `SELECT GET_LOCK(SHA2(CONCAT('nasa-outbox-retention:',DATABASE()),256),0)`
const checkRetention = `SELECT IS_USED_LOCK(SHA2(CONCAT('nasa-outbox-retention:',DATABASE()),256))=CONNECTION_ID()`
const retentionAuthorityGuard = `IS_USED_LOCK(SHA2(CONCAT('nasa-outbox-retention:',DATABASE()),256))=CONNECTION_ID()`
const retentionColumns = `id,event_id,aggregate_type,aggregate_id,event_type,IF(OCTET_LENGTH(payload)<=?,payload,NULL),OCTET_LENGTH(payload),traceparent,tenant,channel`

type retentionCandidate struct {
	id      int64
	event   naoutbox_core.OutboxEvent
	channel string
}

type retentionReader interface {
	// Scan 业务作用：在原持锁连接或其事务中同步核对控制权，包含真实结果关闭。
	// 参数说明：
	// - query：固定内部查询。
	// - args：受信绑定值。
	// - destinations：本次核对目标。
	// 返回：读取及关闭确认才nil，不取替代连接。
	Scan(query string, args []any, destinations ...any) error
}

// retentionGuard 业务作用：固定两种生命周期门禁，结构性排除所有尚未离流的待投递事实。
// 参数说明：
// - dead：true只选择死信，false只选择已投递且非死信。
// 返回：固定内部SQL骨架；毫秒截止由精确DECIMAL比较，不经浮点或越界日期转换。
func retentionGuard(dead bool) string {
	if dead {
		return `dead=1 AND dead_at IS NOT NULL AND UNIX_TIMESTAMP(dead_at)*1000<=?`
	}
	return `dispatched=1 AND dead=0 AND dispatched_at IS NOT NULL AND UNIX_TIMESTAMP(dispatched_at)*1000<=?`
}

// retentionOldestSQL 业务作用：按真实生命周期最小值观察最老候选，避免把自增主键顺序当作投递时间顺序。
// 参数说明：
// - dead：选择dead_at或dispatched_at。
// 返回：只依赖固定列名的聚合查询；非负int64时钟以DECIMAL参与运算，保留精确毫秒。
func retentionOldestSQL(dead bool) string {
	column := "dispatched_at"
	if dead {
		column = "dead_at"
	}
	return `SELECT CAST(ROUND(CAST(? AS DECIMAL(20,0))-MIN(UNIX_TIMESTAMP(` + column + `)*1000)) AS SIGNED) FROM outbox_event WHERE ` + retentionGuard(dead)
}

// checkRetentionAuthority 业务作用：归档移交及删除前复验retention专用锁仍属于原物理会话，失权立即停止。
// 参数说明：
// - reader：原会话或同连接事务，不接受其它来源回退。
// 返回：明确归属本会话才nil；NULL、失权或SQL失败均拒绝副作用。
func checkRetentionAuthority(reader retentionReader) error {
	var owned sql.NullBool
	// 只有同一原物理会话仍被服务端认定持锁才能继续；NULL或失权都不能作为正常空批次放行。
	if err := reader.Scan(checkRetention, nil, &owned); err != nil {
		return err
	}
	if !owned.Valid || !owned.Bool {
		return ErrRetentionAuthority
	}
	return nil
}

// scanRetentionCandidate 业务作用：在任何归档移交前校验完整持久事件，并拒绝数据库截断正文或非法身份。
// 参数说明：
// - scan：当前行的同步Scan，不保留结果流。
// - payloadLimit：允许归档的最大正文长度。
// 返回：独立行值；无效字段、巨量正文、扫描失败均无归档或删除资格。
func scanRetentionCandidate(scan func(...any) error, payloadLimit int) (row retentionCandidate, err error) {
	var payloadBytes int64
	var trace sql.NullString
	if err := scan(&row.id, &row.event.EventID, &row.event.AggregateType, &row.event.AggregateID, &row.event.EventType, &row.event.Payload, &payloadBytes, &trace, &row.event.Tenant, &row.channel); err != nil {
		return row, err
	}
	if trace.Valid {
		row.event.Traceparent = &trace.String
	}
	if row.id <= 0 || payloadBytes < 0 || payloadBytes > int64(payloadLimit) || payloadBytes != int64(len(row.event.Payload)) || !canonicalUUID(row.event.EventID) || naoutbox_core.ValidateEvent(row.event, payloadLimit) != nil {
		return row, ErrDispatchCorrupt
	}
	return row, nil
}

// candidates 业务作用：按主键读取有界终态前缀，整批预检正文、路由及字节上限后才开放归档。
// 参数说明：
// - session：当前持锁原连接。
// - cutoff：已安全减去最小年龄的非负毫秒截止。
// - dead：固定生命周期阶段。
// - limit：已验证的最多10000行。
// 返回：字节预算内有序候选；头行超限或持久事实不合法拒绝，不跳过头行。
func (s *retentionState) candidates(session *natx.Session, cutoff int64, dead bool, limit int) ([]retentionCandidate, error) {
	items := make([]retentionCandidate, 0, limit)
	var used, previous int64
	statement := `SELECT ` + retentionColumns + ` FROM outbox_event WHERE ` + retentionGuard(dead) + ` ORDER BY id ASC LIMIT ?`
	err := session.Query(statement, []any{
		s.payloadLimit,
		cutoff,
		limit,
	}, func(rows *sql.Rows) error {
		for rows.Next() {
			row, err := scanRetentionCandidate(rows.Scan, s.payloadLimit)
			if err != nil {
				return err
			}
			expected, err := s.routing.routes.Resolve(row.event.AggregateType)
			if err != nil || expected != row.channel {
				return ErrMode
			}
			if row.id <= previous || len(items) >= limit {
				return ErrDispatchCorrupt
			}
			previous = row.id
			size := int64(128 + len(row.event.EventID) + len(row.event.AggregateType) + len(row.event.AggregateID) + len(row.event.EventType) + len(row.event.Payload) + len(row.event.Tenant) + len(row.channel))
			if row.event.Traceparent != nil {
				size += int64(len(*row.event.Traceparent))
			}
			if size > s.byteLimit-used {
				if len(items) == 0 {
					return ErrDispatchBudget
				}
				break
			}
			used += size
			items = append(items, row)
		}
		return rows.Err()
	})
	return items, err
}

// sameRetentionCandidate 业务作用：把归档时的完整快照与删除事务中的锁定当前值绑定，避免归档旧内容后删掉新事实。
// 参数说明：
// - before：已确认归档或获准直接清理的原候选。
// - current：原事务当前锁定行。
// 返回：主键、归因、通道与全部事件内容完全一致才true，不做大小写或空白归一化。
func sameRetentionCandidate(before, current retentionCandidate) bool {
	a, b := before.event, current.event
	if before.id != current.id || before.channel != current.channel || a.EventID != b.EventID || a.AggregateType != b.AggregateType || a.AggregateID != b.AggregateID || a.EventType != b.EventType || a.Tenant != b.Tenant || !bytes.Equal(a.Payload, b.Payload) || (a.Traceparent == nil) != (b.Traceparent == nil) {
		return false
	}
	return a.Traceparent == nil || *a.Traceparent == *b.Traceparent
}

// deleteBatch 业务作用：在原持锁连接事务中重锁全部候选，死信处置事实与一条有界DELETE共同提交。
// 参数说明：
// - session：已完成归档且持有retention权威的原会话。
// - items：全部已通过前置的有界候选。
// - cutoff：本阶段固定年龄截止。
// - dead：是否必须持久化独立批准和收据事实。
// 返回：仅COMMIT确认才交付精确行数；任何漂移、行数不符、回滚失败或Unknown均不计当前批次。
func (s *retentionState) deleteBatch(session *natx.Session, items []retentionCandidate, cutoff int64, dead bool) (int, error) {
	deleted := 0
	err := session.Transaction(func(_ context.Context, tx *natx.SessionTransaction) error {
		if err := checkRetentionAuthority(tx); err != nil {
			return err
		}
		read := `SELECT ` + retentionColumns + ` FROM outbox_event WHERE id=? AND ` + retentionGuard(dead) + ` FOR UPDATE`
		for _, before := range items {
			// 归档不持行锁；重新锁定当前终态和年龄后再比对快照，漂移或缺行必须整批回滚。
			current, err := scanRetentionCandidate(func(destinations ...any) error {
				return tx.Scan(read, []any{
					s.payloadLimit,
					before.id,
					cutoff,
				}, destinations...)
			}, s.payloadLimit)
			if err != nil {
				return errors.Join(ErrRetentionChanged, err)
			}
			if !sameRetentionCandidate(before, current) {
				return ErrRetentionChanged
			}
		}
		if dead {
			approval, enabled, err := s.policy.DeadApproval()
			if err != nil || !enabled {
				return ErrInvalid
			}
			for _, row := range items {
				// 重放只接受完全相同的既有处置事实，不能覆盖其它批准或借用另一事件的归档收据。
				if _, err := tx.Exec(`INSERT INTO outbox_dead_disposal(event_id,approval,receipt_event_id) VALUES(?,?,?) ON DUPLICATE KEY UPDATE event_id=outbox_dead_disposal.event_id`, row.event.EventID, approval, row.event.EventID); err != nil {
					return err
				}
				var storedApproval, receipt string
				if err := tx.Scan(`SELECT approval,receipt_event_id FROM outbox_dead_disposal WHERE BINARY event_id=BINARY ? FOR UPDATE`, []any{row.event.EventID}, &storedApproval, &receipt); err != nil {
					return err
				}
				if storedApproval != approval || receipt != row.event.EventID {
					return ErrRetentionChanged
				}
			}
		}
		statement := `DELETE FROM outbox_event WHERE ` + retentionGuard(dead) + ` AND id IN (` + strings.TrimSuffix(strings.Repeat("?,", len(items)), ",") + `) AND ` + retentionAuthorityGuard
		args := make([]any, 1, len(items)+1)
		args[0] = cutoff
		for _, row := range items {
			args = append(args, row.id)
		}
		// 最终SQL再带原会话锁守卫；持久处置与全部删除必须一起成功，部分行数不是可提交前缀。
		result, err := tx.Exec(statement, args...)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if count != int64(len(items)) {
			return ErrRetentionChanged
		}
		deleted = int(count)
		return nil
	})
	if err != nil {
		return 0, retentionPersistenceFailure(err)
	}
	return deleted, nil
}
