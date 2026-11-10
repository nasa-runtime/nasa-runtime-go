package namigrate_pgsql

import (
	"database/sql"

	core "nasa/namigrate-core"
	"nasa/natx"
)

const catalogProjection = `SELECT
CASE WHEN pg_catalog.octet_length(version::text) <= 20 THEN version ELSE NULL END,
CASE WHEN pg_catalog.octet_length(checksum) BETWEEN 1 AND 128 THEN checksum ELSE NULL END,
success FROM `

// validSchema 业务作用：限制schema为可精确引用的单一ASCII标识，拒绝截断、路径和SQL片段。
// 参数说明：
// - schema：宿主声明的目标schema，大小写保留，不做自动默认或归一化。
// 返回：1至63字节且首字母或下划线、其余为字母数字下划线时true。
func validSchema(schema string) bool {
	if len(schema) == 0 || len(schema) > 63 {
		return false
	}
	for i, b := range []byte(schema) {
		letter := b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b == '_'
		if !letter && (i == 0 || b < '0' || b > '9') {
			return false
		}
	}
	return true
}

// sessionIdentity 业务作用：取锁前确认原数据库、backend、schema存在及UTF8编码，不修改search_path。
// 参数说明：
// - session：原来源独占会话。
// - schema：已冻结并通过标识符门禁的精确目标。
// 返回：原数据库及backend身份；缺schema独立拒绝，编码或身份不成立时不取锁。
func sessionIdentity(session *natx.Session, schema string) (string, int64, error) {
	var database, encoding, clientEncoding string
	var pid int64
	var exists bool
	if err := session.Scan("SELECT pg_catalog.current_database(),pg_catalog.pg_backend_pid(),EXISTS(SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname=$1),pg_catalog.current_setting('server_encoding'),pg_catalog.current_setting('client_encoding')", []any{schema}, &database, &pid, &exists, &encoding, &clientEncoding); err != nil {
		return "", 0, err
	}
	if !exists {
		// 不在目标之外创建schema或读取默认路径，缺失目标不能被空历史误判为可开放业务。
		return "", 0, migrationError(core.SchemaNotFound)
	}
	if database == "" || pid <= 0 || encoding != "UTF8" || clientEncoding != "UTF8" {
		return "", 0, ErrAuthority
	}
	return database, pid, nil
}

// readApplied 业务作用：在已持锁的精确schema内读取有界SQLx历史，不依赖临时表或外部search_path。
// 参数说明：
// - session：仍持原会话锁且最终由Source真实退役的物理会话。
// - schema：已验证的原目标标识。
// 返回：缺表为空历史；非普通表、非法字段、重复版本和超限不开放门禁，不创建catalog。
func readApplied(session *natx.Session, schema string) ([]core.AppliedMigration, error) {
	var objects, tables int
	if err := session.Scan("SELECT COUNT(*),COUNT(*) FILTER (WHERE c.relkind='r' AND c.relpersistence='p' AND NOT c.relrowsecurity) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname='_sqlx_migrations'", []any{schema}, &objects, &tables); err != nil {
		return nil, err
	}
	if objects == 0 {
		return nil, nil
	}
	if objects != 1 || tables != 1 {
		// 视图、临时对象及RLS可能隐藏历史，缺少完整可见证据不能开放业务或执行下一份脚本。
		return nil, migrationError(core.InvalidMetadata)
	}
	applied := make([]core.AppliedMigration, 0)
	metadataBytes := 0
	var verdict error
	query := catalogProjection + `"` + schema + `"."_sqlx_migrations" ORDER BY version LIMIT 16385`
	err := session.Query(query, nil, func(rows *sql.Rows) error {
		for rows.Next() {
			if len(applied) == core.MaxMigrations {
				verdict = migrationError(core.Capacity)
				return nil
			}
			var version sql.NullInt64
			var checksum []byte
			var success sql.NullBool
			if err := rows.Scan(&version, &checksum, &success); err != nil {
				return err
			}
			if !version.Valid || !success.Valid || len(checksum) == 0 || len(checksum) > core.MaxChecksumBytes {
				verdict = migrationError(core.InvalidMetadata)
				return nil
			}
			metadataBytes += 32 + len(checksum)
			if metadataBytes > core.MaxMetadataBytes {
				verdict = migrationError(core.Capacity)
				return nil
			}
			applied = append(applied, core.AppliedMigration{
				Version:  version.Int64,
				Checksum: checksum,
				Success:  success.Bool,
			})
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return applied, verdict
}
