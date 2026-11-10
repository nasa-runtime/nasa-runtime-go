package nainbox_mysql

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"nasa/natx"
)

// Schema由宿主显式迁移，固定二进制排序与InnoDB，使精确消息身份和本地业务共同提交。
const Schema = `CREATE TABLE inbox_message (
 consumer_name VARCHAR(128) NOT NULL,
 message_id VARCHAR(190) NOT NULL,
 processed_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 PRIMARY KEY(consumer_name,message_id),
 KEY inbox_message_retention_idx(consumer_name,processed_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`

// closeRows 业务作用：在同一事务继续动作前收束元数据流，保留读取和实际关闭失败。
// 参数说明：
// - rows：本次原连接打开的实际结果流。
// - cause：原读取或结构拒绝原因。
// 返回：两个实际结果共同保留，均成功才nil。
func closeRows(rows *sql.Rows, cause error) error {
	return errors.Join(cause, rows.Close())
}

// validateSchema 业务作用：只读验证标记表的精确比较、原子行引擎和唯一主键，结构不符不开放去重。
// 参数说明：
// - ctx：原准备事务预算。
// - conn：固定来源的同一事务连接。
// 返回：完整三列、InnoDB及唯一完整复合主键符合时nil，不执行DDL或审计触发器、权限及全部会话设置。
func validateSchema(ctx context.Context, conn natx.DBTX) error {
	var client, connection, results string
	if err := conn.QueryRowContext(ctx, `SELECT @@character_set_client,@@character_set_connection,@@character_set_results`).Scan(&client, &connection, &results); err != nil {
		return err
	}
	if client != "utf8mb4" || connection != "utf8mb4" || results != "utf8mb4" {
		// 字段支持UTF8还不足以保证来源不改变身份，整个会话编码必须无损解释原字节。
		return ErrSchema
	}
	var engine string
	if err := conn.QueryRowContext(ctx, `SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='inbox_message'`).Scan(&engine); err != nil {
		return err
	}
	if engine != "InnoDB" {
		// 非事务引擎会让标记提前存在而业务已经回滚，下一轮可能误跳过原业务。
		return ErrSchema
	}
	rows, err := conn.QueryContext(ctx, `SELECT COLUMN_NAME,DATA_TYPE,CHARACTER_MAXIMUM_LENGTH,DATETIME_PRECISION,IS_NULLABLE,EXTRA,COALESCE(CHARACTER_SET_NAME,''),COALESCE(COLLATION_NAME,''),COLUMN_DEFAULT
 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='inbox_message'`)
	if err != nil {
		return err
	}
	seen := make(map[string]bool, 3)
	for rows.Next() {
		var name, kind, nullable, extra, charset, collation string
		var length, precision sql.NullInt64
		var defaultValue sql.NullString
		if err := rows.Scan(&name, &kind, &length, &precision, &nullable, &extra, &charset, &collation, &defaultValue); err != nil {
			return closeRows(rows, err)
		}
		if seen[name] || len(seen) >= 3 || nullable != "NO" {
			return closeRows(rows, ErrSchema)
		}
		seen[name] = true
		switch name {
		case "consumer_name", "message_id":
			maximum := int64(128)
			if name == "message_id" {
				maximum = 190
			}
			if kind != "varchar" || !length.Valid || length.Int64 != maximum || charset != "utf8mb4" || collation != "utf8mb4_bin" || extra != "" || defaultValue.Valid {
				return closeRows(rows, ErrSchema)
			}
		case "processed_at":
			if kind != "timestamp" || !precision.Valid || precision.Int64 != 6 || extra != "" && extra != "DEFAULT_GENERATED" || !defaultValue.Valid || strings.ToLower(defaultValue.String) != "current_timestamp(6)" {
				return closeRows(rows, ErrSchema)
			}
		default:
			return closeRows(rows, ErrSchema)
		}
	}
	if err := closeRows(rows, rows.Err()); err != nil {
		return err
	}
	if len(seen) != 3 {
		return ErrSchema
	}
	keys, err := conn.QueryContext(ctx, `SELECT INDEX_NAME,NON_UNIQUE,SEQ_IN_INDEX,COLUMN_NAME,SUB_PART,INDEX_TYPE,COLLATION
 FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='inbox_message' AND NON_UNIQUE=0 ORDER BY INDEX_NAME,SEQ_IN_INDEX`)
	if err != nil {
		return err
	}
	primary := 0
	for keys.Next() {
		var name, column, kind, direction string
		var nonUnique, sequence int
		var prefix sql.NullInt64
		if err := keys.Scan(&name, &nonUnique, &sequence, &column, &prefix, &kind, &direction); err != nil {
			return closeRows(keys, err)
		}
		expected := "consumer_name"
		if primary == 1 {
			expected = "message_id"
		}
		if primary >= 2 || name != "PRIMARY" || nonUnique != 0 || sequence != primary+1 || column != expected || prefix.Valid || kind != "BTREE" || direction != "A" {
			// 额外唯一约束或前缀主键无法表达精确消息身份，不能用其冲突吸收原输入。
			return closeRows(keys, ErrSchema)
		}
		primary++
	}
	if err := closeRows(keys, keys.Err()); err != nil {
		return err
	}
	if primary != 2 {
		return ErrSchema
	}
	return nil
}
