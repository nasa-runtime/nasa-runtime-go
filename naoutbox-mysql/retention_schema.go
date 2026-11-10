package naoutbox_mysql

import (
	"context"
	"database/sql"

	"nasa/natx"
)

// DeadDisposalSchema由宿主显式迁移；处置事实与源死信删除必须使用同一原生事务。
const DeadDisposalSchema = `CREATE TABLE outbox_dead_disposal (
 event_id CHAR(36) NOT NULL,
 approval VARCHAR(128) NOT NULL,
 receipt_event_id CHAR(36) NOT NULL,
 disposed_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 PRIMARY KEY(event_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`

// validateRetentionSchema 业务作用：核对生命周期索引及原子死信处置结构，在开放清理前拒绝不兼容持久合同。
// 参数说明：
// - ctx：原准备期限。
// - conn：固定来源事务连接。
// - dead：是否要求死信处置表。
// 返回：全部活动结构满足共同提交和有限候选条件时nil；不补建索引或改变既有事实。
func validateRetentionSchema(ctx context.Context, conn natx.DBTX, dead bool) error {
	rows, err := conn.QueryContext(ctx, `SELECT INDEX_NAME,SEQ_IN_INDEX,COLUMN_NAME,SUB_PART FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='outbox_event' AND INDEX_NAME IN ('idx_retention_dispatched','idx_retention_dead') ORDER BY INDEX_NAME,SEQ_IN_INDEX`)
	if err != nil {
		return err
	}
	expected := map[string][]string{
		"idx_retention_dispatched": {
			"dispatched",
			"dead",
			"dispatched_at",
		},
		"idx_retention_dead": {
			"dead",
			"dead_at",
		},
	}
	seen := make(map[string]int, 2)
	for rows.Next() {
		var name, column string
		var sequence int
		var prefix sql.NullInt64
		if err := rows.Scan(&name, &sequence, &column, &prefix); err != nil {
			return closeRows(rows, err)
		}
		columns, ok := expected[name]
		if !ok || sequence != seen[name]+1 || sequence > len(columns) || prefix.Valid || column != columns[sequence-1] {
			return closeRows(rows, ErrSchema)
		}
		seen[name]++
	}
	if err := closeRows(rows, rows.Err()); err != nil {
		return err
	}
	for name, columns := range expected {
		if seen[name] != len(columns) {
			return ErrSchema
		}
	}
	if !dead {
		return nil
	}
	var engine string
	if err := conn.QueryRowContext(ctx, `SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='outbox_dead_disposal'`).Scan(&engine); err != nil {
		return err
	}
	// 非事务引擎不能与源行删除共同回滚，必须在开放死信处置前拒绝该持久合同。
	if engine != "InnoDB" {
		return ErrSchema
	}
	rows, err = conn.QueryContext(ctx, `SELECT COLUMN_NAME,COLUMN_TYPE,IS_NULLABLE,COALESCE(CHARACTER_SET_NAME,'') FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='outbox_dead_disposal'`)
	if err != nil {
		return err
	}
	columns := map[string]string{
		"event_id":         "char(36)",
		"approval":         "varchar(128)",
		"receipt_event_id": "char(36)",
		"disposed_at":      "timestamp(6)",
	}
	for rows.Next() {
		var name, kind, nullable, charset string
		if err := rows.Scan(&name, &kind, &nullable, &charset); err != nil {
			return closeRows(rows, err)
		}
		if columns[name] != kind || nullable != "NO" || name != "disposed_at" && charset != "utf8mb4" {
			return closeRows(rows, ErrSchema)
		}
		delete(columns, name)
	}
	if err := closeRows(rows, rows.Err()); err != nil {
		return err
	}
	if len(columns) != 0 {
		return ErrSchema
	}
	rows, err = conn.QueryContext(ctx, `SELECT INDEX_NAME,NON_UNIQUE,SEQ_IN_INDEX,COLUMN_NAME,SUB_PART FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='outbox_dead_disposal' ORDER BY INDEX_NAME,SEQ_IN_INDEX`)
	if err != nil {
		return err
	}
	primary := false
	for rows.Next() {
		var name, column string
		var nonUnique, sequence int
		var prefix sql.NullInt64
		if err := rows.Scan(&name, &nonUnique, &sequence, &column, &prefix); err != nil {
			return closeRows(rows, err)
		}
		if nonUnique == 0 {
			if primary || name != "PRIMARY" || column != "event_id" || sequence != 1 || prefix.Valid {
				return closeRows(rows, ErrSchema)
			}
			primary = true
		}
	}
	if err := closeRows(rows, rows.Err()); err != nil {
		return err
	}
	if !primary {
		return ErrSchema
	}
	return nil
}
