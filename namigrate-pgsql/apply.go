package namigrate_pgsql

import (
	"context"
	"database/sql"
	"errors"
	"time"

	core "nasa/namigrate-core"
	"nasa/natx"
)

var ErrCatalog = errors.New("namigrate-pgsql: migration catalog unconfirmed")

// qualifiedCatalog 业务作用：固定历史目标为已验证schema的精确对象，避免search_path或临时同名表改变发布位置。
// 参数说明：
// - schema：已经通过单一ASCII标识符门禁的冻结目标。
// 返回：精确引用的SQLx默认catalog标识，不接受SQL片段或动态表名。
func qualifiedCatalog(schema string) string {
	return `"` + schema + `"."_sqlx_migrations"`
}

// applyScripts 业务作用：在原会话锁内审计catalog并按脚本事务声明应用迁移，异常仍保留外层已确认下界。
// 参数说明：
// - ctx：原父执行与日志任务元数据。
// - session：已经持有同域会话锁的原物理连接。
// - database：进入原会话时确认的数据库身份。
// - key：冻结目标的稳定锁域。
// - pid：原backend身份。
// - comparison：当前锁内已完成且允许应用的历史比较。
// - report：外层拥有的已确认提交下界，不能由后续失败或异常倒扣。
// - cancelGate：非事务阶段超时必须停止整份原会话，不另取连接继续。
// 返回：全部pending脚本及必要记账确认才nil；任一步不确认立即停止，不重试SQL或把等待超时当作回滚。
func (s *pgsqlGateState) applyScripts(ctx context.Context, session *natx.Session, database string, key, pid int64, comparison *core.MigrationComparison, report *core.MigrationReport, cancelGate context.CancelFunc) error {
	if err := checkAuthority(session.Scan, database, key, pid, ""); err != nil {
		return err
	}
	table := qualifiedCatalog(s.schema)
	// 不改造已有表；创建后仍审计原对象，避免相似字段、RLS或不完整历史取得发布资格。
	ddl := `CREATE TABLE IF NOT EXISTS ` + table + ` (
version BIGINT PRIMARY KEY,
description TEXT NOT NULL,
installed_on TIMESTAMPTZ NOT NULL DEFAULT pg_catalog.now(),
success BOOLEAN NOT NULL,
checksum BYTEA NOT NULL,
execution_time BIGINT NOT NULL
)`
	if _, err := session.Exec(ddl); err != nil {
		return err
	}
	if err := validateApplyCatalog(session, s.schema); err != nil {
		return err
	}
	pending := make(map[int64]bool)
	for _, version := range comparison.Snapshot().Pending {
		pending[version] = true
	}
	*report = core.MigrationReport{
		Mode:     core.Apply,
		Embedded: len(s.embedded),
	}
	for _, script := range s.scripts {
		if !pending[script.Version] {
			continue
		}
		if script.NonTransactional {
			if err := s.applyNonTransactional(ctx, session, database, key, pid, table, script, report, cancelGate); err != nil {
				return err
			}
			continue
		}
		if err := s.applyScript(ctx, session, database, key, pid, table, script, report); err != nil {
			return err
		}
	}
	return nil
}

// applyScript 业务作用：将原SQL与成功历史绑定同一原生事务，只有COMMIT确认后才累计应用事实。
// 参数说明：
// - ctx：原父执行与日志context，不获得新的步骤预算。
// - session：原持锁物理会话。
// - database：原数据库身份。
// - key：原会话锁域。
// - pid：原backend身份。
// - table：精确引用且已审计的原catalog。
// - script：冻结的普通事务脚本与原字节SHA384。
// - report：真实提交确认时立即更新的外层下界。
// 返回：业务SQL、历史、原COMMIT和elapsed更新确认时nil；回滚失败或提交未知保留原证据，不自动重执。
func (s *pgsqlGateState) applyScript(ctx context.Context, session *natx.Session, database string, key, pid int64, table string, script MigrationScriptSnapshot, report *core.MigrationReport) error {
	if err := checkAuthority(session.Scan, database, key, pid, ""); err != nil {
		return err
	}
	started := time.Now()
	err := session.Transaction(func(_ context.Context, tx *natx.SessionTransaction) error {
		var installed string
		// LOCAL设置把未限定业务对象固定到精确schema，pg_temp显式放末尾避免临时影子；事务结束自动恢复原路径。
		path := `"` + s.schema + `",pg_catalog,pg_temp`
		if err := tx.Scan("SELECT pg_catalog.set_config('search_path',$1,true)", []any{path}, &installed); err != nil {
			return err
		}
		if err := checkAuthority(tx.Scan, database, key, pid, s.schema); err != nil {
			return err
		}
		if _, err := tx.Exec(script.SQL); err != nil {
			return err
		}
		// SQL完成后仍须复验原权威；失锁或路径变化时回滚本事务，不能发布另一backend或目标的执行历史。
		if err := checkAuthority(tx.Scan, database, key, pid, s.schema); err != nil {
			return err
		}
		result, err := tx.Exec("INSERT INTO "+table+"(version,description,success,checksum,execution_time) VALUES($1,$2,TRUE,$3,-1)", script.Version, script.Description, script.Checksum)
		if err != nil {
			return err
		}
		return oneRow(result)
	})
	if err != nil {
		return err
	}
	// 已确认提交先发布到外层账目，后续计时、日志、解锁或关闭异常不能抹去已经持久的迁移。
	report.Applied++
	if err := checkAuthority(session.Scan, database, key, pid, ""); err != nil {
		return err
	}
	elapsed := time.Since(started).Nanoseconds()
	if elapsed < 1 {
		elapsed = 1
	}
	result, err := session.Exec("UPDATE "+table+" SET execution_time=$1 WHERE version=$2 AND checksum=$3 AND success=TRUE", elapsed, script.Version, script.Checksum)
	if err != nil {
		return err
	}
	if err := oneRow(result); err != nil {
		return err
	}
	gateLogger.InfoContext(ctx, "PostgreSQL migration script committed", "operation", "script_committed", "confirmed_applied", report.Applied)
	return nil
}

// checkAuthority 业务作用：以原backend持锁证据核实执行和历史发布权限，不用再次取锁掩盖失权或增加递归计数。
// 参数说明：
// - scan：原Session或其结构化事务的同步读取能力。
// - database：原数据库身份。
// - key：原稳定锁域。
// - pid：原backend身份。
// - schema：事务内要求的精确当前schema，空值表示不改变外层原search_path。
// 返回：同库、同backend且仍持ExclusiveLock为nil；要求schema时还须精确匹配，证据不足立即拒绝。
func checkAuthority(scan func(string, []any, ...any) error, database string, key, pid int64, schema string) error {
	var actualDatabase string
	var actualPID int64
	var held bool
	var currentSchema sql.NullString
	query := `SELECT pg_catalog.current_database(),pg_catalog.pg_backend_pid(),EXISTS(
SELECT 1 FROM pg_catalog.pg_locks WHERE locktype='advisory' AND pid=pg_catalog.pg_backend_pid()
AND classid=(($1::bigint>>32)&4294967295)::oid AND objid=($1::bigint&4294967295)::oid
AND objsubid=1 AND mode='ExclusiveLock' AND granted),pg_catalog.current_schema()`
	if err := scan(query, []any{key}, &actualDatabase, &actualPID, &held, &currentSchema); err != nil {
		return err
	}
	if actualDatabase != database || actualPID != pid || !held || schema != "" && (!currentSchema.Valid || currentSchema.String != schema) {
		// 节点、锁或目标路径缺乏原证据时不能继续写入历史，原事务回滚及物理退役由既有作用域负责。
		return ErrAuthority
	}
	return nil
}

// oneRow 业务作用：只接受必要历史单行写入的原驱动凭据，拒绝未知或矛盾影响数量。
// 参数说明：
// - result：原同步SQL写入凭据。
// 返回：明确影响1行才nil；缺凭据、读取失败或其它数量拒绝，不格式化原原因。
func oneRow(result sql.Result) error {
	if result == nil {
		return ErrCatalog
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return ErrCatalog
	}
	return nil
}
