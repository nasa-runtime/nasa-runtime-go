package nainbox_mysql

import (
	"context"
	"database/sql"

	"nasa/natx"
)

// validateInboxRetentionIndex 业务作用：清理接流前证明消费者与处理时刻有完整有序索引，避免批量删除退化为无界表扫描。
// 参数说明：
// - ctx：原准备事务预算。
// - conn：已核对标记表的同源事务连接。
// 返回：固定保留索引恰有两个完整升序BTREE列时nil；缺失、前缀或额外列均拒绝，不执行DDL。
func validateInboxRetentionIndex(ctx context.Context, conn natx.DBTX) error {
	rows, err := conn.QueryContext(ctx, `SELECT SEQ_IN_INDEX,COLUMN_NAME,SUB_PART,INDEX_TYPE,COLLATION,NON_UNIQUE,IS_VISIBLE
 FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='inbox_message' AND INDEX_NAME='inbox_message_retention_idx' ORDER BY SEQ_IN_INDEX`)
	if err != nil {
		return err
	}
	seen := 0
	for rows.Next() {
		var sequence, nonUnique int
		var column, kind, direction, visible string
		var prefix sql.NullInt64
		if err := rows.Scan(&sequence, &column, &prefix, &kind, &direction, &nonUnique, &visible); err != nil {
			return closeRows(rows, err)
		}
		expected := "consumer_name"
		if seen == 1 {
			expected = "processed_at"
		}
		if seen >= 2 || sequence != seen+1 || column != expected || prefix.Valid || kind != "BTREE" || direction != "A" || nonUnique != 1 || visible != "YES" {
			return closeRows(rows, ErrSchema)
		}
		seen++
	}
	if err := closeRows(rows, rows.Err()); err != nil {
		return err
	}
	if seen != 2 {
		return ErrSchema
	}
	return nil
}
