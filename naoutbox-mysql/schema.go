package naoutbox_mysql

import (
	"context"
	"database/sql"
	"errors"

	"nasa/natx"
)

// Schema由宿主迁移执行，沿用共享outbox_event字段和索引；构造器不隐式执行DDL。
const Schema = `CREATE TABLE outbox_event (
 id BIGINT NOT NULL AUTO_INCREMENT,
 event_id CHAR(36) NOT NULL,
 aggregate_type VARCHAR(128) NOT NULL,
 aggregate_id VARCHAR(190) NOT NULL,
 event_type VARCHAR(128) NOT NULL,
 payload LONGBLOB NOT NULL,
 traceparent VARCHAR(64) NULL,
 tenant VARCHAR(256) NOT NULL DEFAULT 'system',
 channel VARCHAR(64) NOT NULL DEFAULT 'global',
 dispatched TINYINT NOT NULL DEFAULT 0,
 attempts INT NOT NULL DEFAULT 0,
 dead TINYINT NOT NULL DEFAULT 0,
 dead_at TIMESTAMP(6) NULL,
 created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
 dispatched_at TIMESTAMP NULL,
 PRIMARY KEY (id),
 UNIQUE KEY uk_event_id (event_id),
 KEY idx_dispatchable (dispatched,dead,id),
 KEY idx_channel_dispatchable (channel,dispatched,dead,id),
 KEY idx_tenant_dispatchable (tenant,dispatched,dead,id),
 KEY idx_retention_dispatched (dispatched,dead,dispatched_at),
 KEY idx_retention_dead (dead,dead_at),
 KEY idx_dead (dead,id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`

const insertEvent = `INSERT INTO outbox_event
 (event_id,aggregate_type,aggregate_id,event_type,payload,traceparent,tenant,channel,dispatched,attempts,dead,dead_at,created_at,dispatched_at)
 VALUES (?,?,?,?,?,?,?,?,0,0,0,NULL,CURRENT_TIMESTAMP,NULL)`

type columnSpec struct {
	name      string
	kind      string
	length    int64
	precision int64
	nullable  string
	extra     string
	charset   string
}

// closeRows 业务作用：保证同一连接上的元数据结果流实际关闭，并保留关闭失败。
// 参数说明：
// - rows：本次已打开的元数据流。
// - cause：原读取或结构拒绝原因，可为nil。
// 返回：原失败及实际Close证据，均成功才nil。
func closeRows(rows *sql.Rows, cause error) error {
	return errors.Join(cause, rows.Close())
}

// validateSchema 业务作用：只读验证追加所需的原子引擎、字段和唯一身份，不猜测共享配额或分片模式。
// 参数说明：
// - ctx：原准备预算。
// - conn：固定来源事务连接。
// 返回：字段、目标完整唯一索引和global无配额事实满足时nil；任何偏差拒绝，不改变既有记录。
func validateSchema(ctx context.Context, conn natx.DBTX) error {
	return validateSchemaWithRouting(ctx, conn, nil)
}

// validateSchemaWithRouting 业务作用：在同一原连接核对追加结构及冻结路由，不允许已有事件被新声明静默重分片。
// 参数说明：
// - ctx：原启动检查预算，不按查询续期。
// - conn：原同源事务连接。
// - routing：固定写侧策略；nil表示global投递者原有合同。
// 返回：全部结构、路由及无配额事实成立时nil；冲突拒绝，不更改表或现有事件。
func validateSchemaWithRouting(ctx context.Context, conn natx.DBTX, routing *channelPolicy) error {
	var clientCharset, connectionCharset, resultCharset string
	if err := conn.QueryRowContext(ctx, `SELECT @@character_set_client,@@character_set_connection,@@character_set_results`).Scan(&clientCharset, &connectionCharset, &resultCharset); err != nil {
		return err
	}
	// 列能保存UTF-8还不够；会话若把Go字节按另一字符集解释，会在成功写入时改变事件身份与正文归属。
	if clientCharset != "utf8mb4" || connectionCharset != "utf8mb4" || resultCharset != "utf8mb4" {
		return ErrSchema
	}
	var engine string
	if err := conn.QueryRowContext(ctx, `SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='outbox_event'`).Scan(&engine); err != nil {
		return err
	}
	if engine != "InnoDB" {
		return ErrSchema
	}
	rows, err := conn.QueryContext(ctx, `SELECT COLUMN_NAME,DATA_TYPE,CHARACTER_MAXIMUM_LENGTH,DATETIME_PRECISION,IS_NULLABLE,EXTRA,COALESCE(CHARACTER_SET_NAME,'')
 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='outbox_event'`)
	if err != nil {
		return err
	}
	columns := make(map[string]columnSpec)
	for rows.Next() {
		var column columnSpec
		var length, precision sql.NullInt64
		if err := rows.Scan(&column.name, &column.kind, &length, &precision, &column.nullable, &column.extra, &column.charset); err != nil {
			return closeRows(rows, err)
		}
		column.length, column.precision = length.Int64, precision.Int64
		columns[column.name] = column
		if len(columns) > 15 {
			return closeRows(rows, ErrSchema)
		}
	}
	if err := closeRows(rows, rows.Err()); err != nil {
		return err
	}
	if len(columns) != 15 {
		return ErrSchema
	}
	for _, spec := range []columnSpec{
		{
			name:     "id",
			kind:     "bigint",
			nullable: "NO",
			extra:    "auto_increment",
		},
		{
			name:     "event_id",
			kind:     "char",
			length:   36,
			nullable: "NO",
		},
		{
			name:     "aggregate_type",
			kind:     "varchar",
			length:   128,
			nullable: "NO",
		},
		{
			name:     "aggregate_id",
			kind:     "varchar",
			length:   190,
			nullable: "NO",
		},
		{
			name:     "event_type",
			kind:     "varchar",
			length:   128,
			nullable: "NO",
		},
		{
			name:     "payload",
			kind:     "longblob",
			length:   4294967295,
			nullable: "NO",
		},
		{
			name:     "traceparent",
			kind:     "varchar",
			length:   64,
			nullable: "YES",
		},
		{
			name:     "tenant",
			kind:     "varchar",
			length:   256,
			nullable: "NO",
		},
		{
			name:     "channel",
			kind:     "varchar",
			length:   64,
			nullable: "NO",
		},
		{
			name:     "dispatched",
			kind:     "tinyint",
			nullable: "NO",
		},
		{
			name:     "attempts",
			kind:     "int",
			nullable: "NO",
		},
		{
			name:     "dead",
			kind:     "tinyint",
			nullable: "NO",
		},
		{
			name:      "dead_at",
			kind:      "timestamp",
			precision: 6,
			nullable:  "YES",
		},
		{
			name:     "created_at",
			kind:     "timestamp",
			nullable: "NO",
		},
		{
			name:     "dispatched_at",
			kind:     "timestamp",
			nullable: "YES",
		},
	} {
		actual, ok := columns[spec.name]
		if !ok || actual.kind != spec.kind || actual.length != spec.length || actual.precision != spec.precision || actual.nullable != spec.nullable || spec.extra != "" && actual.extra != spec.extra {
			return ErrSchema
		}
		if (actual.kind == "char" || actual.kind == "varchar") && actual.charset != "utf8mb4" {
			return ErrSchema
		}
	}
	indexes, err := conn.QueryContext(ctx, `SELECT INDEX_NAME,NON_UNIQUE,SEQ_IN_INDEX,COLUMN_NAME,SUB_PART FROM information_schema.STATISTICS
 WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='outbox_event' ORDER BY INDEX_NAME,SEQ_IN_INDEX`)
	if err != nil {
		return err
	}
	primary, unique := 0, 0
	for indexes.Next() {
		var name, column string
		var nonUnique, sequence int
		var prefix sql.NullInt64
		if err := indexes.Scan(&name, &nonUnique, &sequence, &column, &prefix); err != nil {
			return closeRows(indexes, err)
		}
		if nonUnique != 0 {
			continue
		}
		switch name {
		case "PRIMARY":
			if column != "id" || sequence != 1 || prefix.Valid || primary != 0 {
				return closeRows(indexes, ErrSchema)
			}
			primary++
		case "uk_event_id":
			if column != "event_id" || sequence != 1 || prefix.Valid || unique != 0 {
				return closeRows(indexes, ErrSchema)
			}
			unique++
		default:
			return closeRows(indexes, ErrSchema)
		}
	}
	if err := closeRows(indexes, indexes.Err()); err != nil {
		return err
	}
	if primary != 1 || unique != 1 {
		return ErrSchema
	}
	var incompatible bool
	if routing != nil && routing.laneMode {
		if err := validateStoredChannels(ctx, conn, routing); err != nil {
			return err
		}
	} else {
		if err := conn.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM outbox_event WHERE BINARY channel<>BINARY 'global' LIMIT 1)`).Scan(&incompatible); err != nil {
			return err
		}
		// 共享库已有lane事实时不能开放旧global模式，避免同一事件落入不同投递权威。
		if incompatible {
			return ErrMode
		}
	}
	var quotaTables int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='outbox_tenant_quota'`).Scan(&quotaTables); err != nil {
		return err
	}
	if quotaTables > 0 {
		if err := conn.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM outbox_tenant_quota LIMIT 1)`).Scan(&incompatible); err != nil {
			return err
		}
		// 本写侧没有配额预留和释放，已有账本意味着不能证明省略记账仍然安全。
		if incompatible {
			return ErrMode
		}
	}
	return nil
}
