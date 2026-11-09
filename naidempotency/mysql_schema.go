package naidempotency

import (
	"context"
	"database/sql"
	"errors"

	"nasa/natx"
)

// MySQLSchema供宿主迁移创建共享协议表；VARBINARY保证四段身份按原字节比较，不继承宽松collation。
// 表名、字段与五分钟在途租约沿持久协议，DATETIME租约固定UTC，不由构造器隐式执行或改写已有表。
const MySQLSchema = `CREATE TABLE idempotency_record_v2 (
 tenant VARBINARY(128) NOT NULL,
 subject VARBINARY(190) NOT NULL,
 route_id VARBINARY(190) NOT NULL,
 client_key VARBINARY(190) NOT NULL,
 fingerprint BINARY(32) NOT NULL,
 lease BINARY(16) NOT NULL,
 state TINYINT NOT NULL,
 status SMALLINT UNSIGNED NULL,
 body LONGBLOB NULL,
 headers LONGBLOB NULL,
 lease_expires_at DATETIME(6) NOT NULL,
 created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
 updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
 PRIMARY KEY (tenant, subject, route_id, client_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`

const mysqlInsert = `INSERT INTO idempotency_record_v2
 (tenant, subject, route_id, client_key, fingerprint, lease, state, status, body, headers, lease_expires_at)
 VALUES (?, ?, ?, ?, ?, ?, 0, NULL, NULL, NULL, DATE_ADD(UTC_TIMESTAMP(6), INTERVAL 5 MINUTE))`

const mysqlTakeover = `UPDATE idempotency_record_v2 SET fingerprint = ?, lease = ?,
 lease_expires_at = DATE_ADD(UTC_TIMESTAMP(6), INTERVAL 5 MINUTE), status = NULL, body = NULL, headers = NULL
 WHERE tenant = ? AND subject = ? AND route_id = ? AND client_key = ?
 AND state = 0 AND fingerprint = ? AND lease_expires_at < UTC_TIMESTAMP(6)`

const mysqlComplete = `UPDATE idempotency_record_v2 SET state = 1, status = ?, body = ?, headers = ?
 WHERE tenant = ? AND subject = ? AND route_id = ? AND client_key = ?
 AND state = 0 AND fingerprint = ? AND lease = ?`

const mysqlAbort = `DELETE FROM idempotency_record_v2
 WHERE tenant = ? AND subject = ? AND route_id = ? AND client_key = ?
 AND state = 0 AND fingerprint = ? AND lease = ?`

const maxStoredHeadersJSON = 6*MaxHeaderBytes + 32*MaxHeaders + 2

const mysqlExisting = `SELECT state, fingerprint, status, OCTET_LENGTH(body), OCTET_LENGTH(headers),
 IF(OCTET_LENGTH(body) <= ?, body, NULL), IF(OCTET_LENGTH(headers) <= ?, headers, NULL)
 FROM idempotency_record_v2
 WHERE tenant = ? AND subject = ? AND route_id = ? AND client_key = ? FOR UPDATE`

type mysqlColumn struct {
	name       string
	kind       string
	length     int64
	precision  int64
	nullable   string
	columnType string
}

// validateMySQLSchema 业务作用：在接流前只读确认精确身份、原子行引擎及完整字段，拒绝模糊主键和额外唯一约束。
// 参数说明：
// - ctx：原启动预算。
// - conn：固定来源内的当前事务连接。
// 返回：必需字段、精度、可空性及唯一复合主键均满足时nil；只读失败或任何偏差拒绝，不修改已有表。
func validateMySQLSchema(ctx context.Context, conn natx.DBTX) error {
	var engine string
	if err := conn.QueryRowContext(ctx, `SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'idempotency_record_v2'`).Scan(&engine); err != nil {
		return err
	}
	if engine != "InnoDB" {
		return ErrMySQLSchema
	}
	rows, err := conn.QueryContext(ctx, `SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, DATETIME_PRECISION, IS_NULLABLE, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'idempotency_record_v2'`)
	if err != nil {
		return err
	}
	columns := make(map[string]mysqlColumn)
	for rows.Next() {
		var column mysqlColumn
		var length, precision sql.NullInt64
		if err := rows.Scan(&column.name, &column.kind, &length, &precision, &column.nullable, &column.columnType); err != nil {
			return rowsFailure(rows, err)
		}
		column.length, column.precision = length.Int64, precision.Int64
		columns[column.name] = column
		if len(columns) > 13 {
			return rowsFailure(rows, ErrMySQLSchema)
		}
	}
	if err := rowsFailure(rows, rows.Err()); err != nil {
		return err
	}
	if len(columns) != 13 {
		return ErrMySQLSchema
	}
	for _, wanted := range []mysqlColumn{
		{
			name:     "tenant",
			kind:     "varbinary",
			length:   128,
			nullable: "NO",
		},
		{
			name:     "subject",
			kind:     "varbinary",
			length:   190,
			nullable: "NO",
		},
		{
			name:     "route_id",
			kind:     "varbinary",
			length:   190,
			nullable: "NO",
		},
		{
			name:     "client_key",
			kind:     "varbinary",
			length:   190,
			nullable: "NO",
		},
		{
			name:     "fingerprint",
			kind:     "binary",
			length:   32,
			nullable: "NO",
		},
		{
			name:     "lease",
			kind:     "binary",
			length:   16,
			nullable: "NO",
		},
		{
			name:     "state",
			kind:     "tinyint",
			nullable: "NO",
		},
		{
			name:       "status",
			kind:       "smallint",
			nullable:   "YES",
			columnType: "smallint unsigned",
		},
		{
			name:     "body",
			kind:     "longblob",
			length:   4294967295,
			nullable: "YES",
		},
		{
			name:     "headers",
			kind:     "longblob",
			length:   4294967295,
			nullable: "YES",
		},
		{
			name:      "lease_expires_at",
			kind:      "datetime",
			precision: 6,
			nullable:  "NO",
		},
		{
			name:     "created_at",
			kind:     "timestamp",
			nullable: "NO",
		},
		{
			name:     "updated_at",
			kind:     "timestamp",
			nullable: "NO",
		},
	} {
		actual, ok := columns[wanted.name]
		if !ok || actual.kind != wanted.kind || actual.length != wanted.length || actual.precision != wanted.precision || actual.nullable != wanted.nullable || wanted.columnType != "" && actual.columnType != wanted.columnType {
			return ErrMySQLSchema
		}
	}
	indexes, err := conn.QueryContext(ctx, `SELECT INDEX_NAME, NON_UNIQUE, SEQ_IN_INDEX, COLUMN_NAME, SUB_PART FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'idempotency_record_v2' ORDER BY INDEX_NAME, SEQ_IN_INDEX`)
	if err != nil {
		return err
	}
	keys := []string{
		"tenant",
		"subject",
		"route_id",
		"client_key",
	}
	primary := 0
	for indexes.Next() {
		var name, column string
		var nonUnique, sequence int
		var prefix sql.NullInt64
		if err := indexes.Scan(&name, &nonUnique, &sequence, &column, &prefix); err != nil {
			return rowsFailure(indexes, err)
		}
		if name == "PRIMARY" {
			if primary >= len(keys) || nonUnique != 0 || sequence != primary+1 || column != keys[primary] || prefix.Valid {
				return rowsFailure(indexes, ErrMySQLSchema)
			}
			primary++
		} else if nonUnique == 0 {
			return rowsFailure(indexes, ErrMySQLSchema)
		}
	}
	if err := rowsFailure(indexes, indexes.Err()); err != nil {
		return err
	}
	if primary != len(keys) {
		return ErrMySQLSchema
	}
	return nil
}

// rowsFailure 业务作用：始终关闭元数据行并保留关闭失败，避免在同一事务内遗留未结束的结果流。
// 参数说明：
// - rows：本次实际打开的行迭代器。
// - cause：读取或结构拒绝原因，可为nil。
// 返回：读取与实际Close错误共同保留，均成功才返回nil。
func rowsFailure(rows *sql.Rows, cause error) error {
	closeErr := rows.Close()
	return errors.Join(cause, closeErr)
}
