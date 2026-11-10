package namigrate

import (
	"database/sql"
	"strings"

	"nasa/natx"
)

// validateApplyCatalog 业务作用：任何历史写入前确认SQLx六列、事务引擎和完整版本主键，避免部分记录被误认为迁移成功。
// 参数说明：
// - session：已经持有原迁移锁的唯一MySQL会话。
// 返回：原catalog结构满足写入及回滚要求才nil；额外列、类型、可空性、默认时间、可见触发器或主键不符拒绝，不改造已有表。
func validateApplyCatalog(session *natx.Session) error {
	var engine, kind string
	if err := session.Scan("SELECT ENGINE,TABLE_TYPE FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='_sqlx_migrations'", nil, &engine, &kind); err != nil {
		return err
	}
	if engine != "InnoDB" || kind != "BASE TABLE" {
		// 必要历史依赖事务回滚；非事务表不能以相同字段形状取得执行资格。
		return ErrCatalog
	}
	seen := make(map[string]bool)
	err := session.Query("SELECT COLUMN_NAME,DATA_TYPE,COLUMN_TYPE,IS_NULLABLE,CHARACTER_SET_NAME,COLUMN_DEFAULT FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='_sqlx_migrations' ORDER BY ORDINAL_POSITION LIMIT 7", nil, func(rows *sql.Rows) error {
		for rows.Next() {
			var name, dataType, columnType, nullable string
			var charset, defaultValue sql.NullString
			if err := rows.Scan(&name, &dataType, &columnType, &nullable, &charset, &defaultValue); err != nil {
				return err
			}
			if seen[name] || len(seen) == 6 || nullable != "NO" {
				return ErrCatalog
			}
			seen[name] = true
			valid := false
			switch name {
			case "version", "execution_time":
				valid = dataType == "bigint" && !strings.Contains(columnType, "unsigned")
			case "description":
				valid = dataType == "text" && charset.Valid && charset.String == "utf8mb4"
			case "installed_on":
				valid = dataType == "timestamp" && defaultValue.Valid && strings.HasPrefix(strings.ToUpper(defaultValue.String), "CURRENT_TIMESTAMP")
			case "success":
				valid = dataType == "tinyint" && !strings.Contains(columnType, "unsigned")
			case "checksum":
				valid = dataType == "blob"
			}
			if !valid {
				return ErrCatalog
			}
		}
		return rows.Err()
	})
	if err != nil {
		return err
	}
	if len(seen) != 6 {
		return ErrCatalog
	}
	columns := 0
	err = session.Query("SELECT COLUMN_NAME,SEQ_IN_INDEX,SUB_PART,NON_UNIQUE,INDEX_TYPE,COLLATION FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='_sqlx_migrations' AND index_name='PRIMARY' ORDER BY SEQ_IN_INDEX LIMIT 2", nil, func(rows *sql.Rows) error {
		for rows.Next() {
			columns++
			var column, indexType, collation string
			var position, nonUnique int
			var prefix sql.NullInt64
			if err := rows.Scan(&column, &position, &prefix, &nonUnique, &indexType, &collation); err != nil {
				return err
			}
			if columns != 1 || column != "version" || position != 1 || prefix.Valid || nonUnique != 0 || indexType != "BTREE" || collation != "A" {
				return ErrCatalog
			}
		}
		return rows.Err()
	})
	if err != nil {
		return err
	}
	if columns != 1 {
		return ErrCatalog
	}
	var triggers int
	if err := session.Scan("SELECT COUNT(*) FROM information_schema.triggers WHERE trigger_schema=DATABASE() AND event_object_table='_sqlx_migrations'", nil, &triggers); err != nil {
		return err
	}
	if triggers != 0 {
		// 可见触发器可能改写必要历史凭据；不执行后再凭行数猜测其外部副作用。
		return ErrCatalog
	}
	return nil
}
