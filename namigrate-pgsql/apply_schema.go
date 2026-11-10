package namigrate_pgsql

import (
	"database/sql"
	"strings"

	"nasa/natx"
)

// validateApplyCatalog 业务作用：发布成功历史前核实永久SQLx表、完整基本类型、版本主键和无隐藏行策略。
// 参数说明：
// - session：已经持有原迁移会话锁的物理连接。
// - schema：已验证且精确引用的原目标。
// 返回：六列、时间默认值、完整主键及无RLS或用户触发器时nil；不一致拒绝，不自动改造已有对象。
func validateApplyCatalog(session *natx.Session, schema string) error {
	var valid bool
	if err := session.Scan("SELECT c.relkind='r' AND c.relpersistence='p' AND NOT c.relrowsecurity FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname='_sqlx_migrations'", []any{schema}, &valid); err != nil {
		return err
	}
	if !valid {
		return ErrCatalog
	}
	seen := make(map[string]bool)
	err := session.Query("SELECT a.attname,a.atttypid::bigint,a.attnotnull,pg_catalog.pg_get_expr(d.adbin,d.adrelid) FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid=a.attrelid JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum WHERE n.nspname=$1 AND c.relname='_sqlx_migrations' AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum LIMIT 7", []any{schema}, func(rows *sql.Rows) error {
		for rows.Next() {
			var name string
			var oid int64
			var notNull bool
			var defaultValue sql.NullString
			if err := rows.Scan(&name, &oid, &notNull, &defaultValue); err != nil {
				return err
			}
			if seen[name] || len(seen) == 6 || !notNull {
				return ErrCatalog
			}
			seen[name] = true
			valid := false
			switch name {
			case "version", "execution_time":
				valid = oid == 20
			case "description":
				valid = oid == 25
			case "installed_on":
				d := strings.ToLower(strings.ReplaceAll(defaultValue.String, " ", ""))
				valid = oid == 1184 && defaultValue.Valid && (d == "now()" || d == "pg_catalog.now()" || d == "current_timestamp")
			case "success":
				valid = oid == 16
			case "checksum":
				valid = oid == 17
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
	var primary int
	if err := session.Scan("SELECT COUNT(*) FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid=i.indrelid JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid AND a.attname='version' JOIN pg_catalog.pg_class ic ON ic.oid=i.indexrelid JOIN pg_catalog.pg_am am ON am.oid=ic.relam JOIN pg_catalog.pg_opclass op ON op.oid=i.indclass[0] WHERE n.nspname=$1 AND c.relname='_sqlx_migrations' AND i.indisprimary AND i.indisunique AND i.indisvalid AND i.indisready AND i.indislive AND i.indnatts=1 AND i.indnkeyatts=1 AND i.indkey[0]=a.attnum AND i.indoption[0]=0 AND i.indexprs IS NULL AND i.indpred IS NULL AND am.amname='btree' AND op.opcdefault", []any{schema}, &primary); err != nil {
		return err
	}
	if primary != 1 {
		// 缺少原版本的完整唯一主键时，不能把相同版本的多条历史当作一份提交事实。
		return ErrCatalog
	}
	var triggers int
	if err := session.Scan("SELECT COUNT(*) FROM pg_catalog.pg_trigger t JOIN pg_catalog.pg_class c ON c.oid=t.tgrelid JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname='_sqlx_migrations' AND NOT t.tgisinternal", []any{schema}, &triggers); err != nil {
		return err
	}
	if triggers != 0 {
		return ErrCatalog
	}
	return nil
}
