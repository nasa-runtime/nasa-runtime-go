package namigrate

import (
	"context"
	"database/sql"
	"errors"
	"time"

	core "nasa/namigrate-core"
	"nasa/natx"
)

var ErrAuthority = errors.New("namigrate: MySQL migration session authority unconfirmed")
var ErrCatalog = errors.New("namigrate: MySQL migration catalog unconfirmed")

const migrationCatalogSchema = `CREATE TABLE IF NOT EXISTS _sqlx_migrations (
version BIGINT PRIMARY KEY,
description TEXT NOT NULL,
installed_on TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
success BOOLEAN NOT NULL,
checksum BLOB NOT NULL,
execution_time BIGINT NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`

type migrationAuthority struct {
	database     string
	lock         string
	connectionID int64
}

// apply 业务作用：在同一原生会话锁内核对历史、执行有序脚本并保留已确认应用下界。
// 参数说明：
// - ctx：原父执行及关闭预算。
// - started：门禁入口时刻，取池及取锁不能刷新该阶段预算。
// - report：外层拥有的完成下界，提交确认时立即更新，异常退出也供最终观察保留原事实。
// 返回：错误及有限日志类别；任一步不确认立即停止，不重试脚本或替换连接。
func (s *mysqlGateState) apply(ctx context.Context, started time.Time, report *core.MigrationReport) (err error, category int) {
	budget := newLockBudget(ctx, started, s.lockTimeoutMS)
	defer budget.cancel()
	defer budget.finish()
	var verdict error
	err = s.source.WithSession(budget.ctx, func(scopeCtx context.Context, session *natx.Session) error {
		authority, cause := acquireMigrationLock(scopeCtx, session)
		if cause != nil {
			return cause
		}
		// 锁确认后结束附加截止，后续DDL只受原父context约束，不能因锁阶段期限再次取消已开始的迁移。
		if budget.finish() || scopeCtx.Err() != nil {
			return ErrAuthority
		}
		gateLogger.InfoContext(ctx, "MySQL migration session lock acquired", "operation", "locked")
		applied, cause := readApplied(session)
		if cause != nil {
			if known, ok := cause.(*core.MigrationError); ok {
				verdict = known
			} else {
				return cause
			}
		}
		var comparison *core.MigrationComparison
		if verdict == nil {
			comparison, cause = core.CompareMigrations(s.embedded, applied)
			if cause != nil {
				verdict = cause
			} else {
				verdict = comparison.EnsureApplicable(s.ignoreExtra)
			}
		}
		if verdict == nil {
			// 先拒绝dirty与漂移，再创建或审计catalog，不能用新表掩盖已有未完成事实。
			if _, cause := session.Exec(migrationCatalogSchema); cause != nil {
				return cause
			}
			if cause := validateApplyCatalog(session); cause != nil {
				return cause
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
				if !pending[script.state.version] {
					continue
				}
				if cause := applyScript(scopeCtx, session, authority, script, report); cause != nil {
					return cause
				}
			}
		}
		var released sql.NullInt64
		// 未确认解锁时保持门禁失败；不再发送补偿或重试，原Source仍必须完成真实物理退役。
		if cause := session.Scan("SELECT RELEASE_LOCK(?)", []any{authority.lock}, &released); cause != nil {
			return cause
		}
		if !released.Valid || released.Int64 != 1 {
			return ErrAuthority
		}
		gateLogger.InfoContext(ctx, "MySQL migration session lock released", "operation", "unlocked")
		return nil
	})
	if budget.finish() {
		failure, _ := core.NewMigrationError(core.MigrationErrorDetails{
			Kind:      core.LockTimeout,
			TimeoutMS: s.lockTimeoutMS,
		}, err)
		return failure, 3
	}
	if err != nil {
		if ctx.Err() != nil {
			category = 2
		}
		return backend(err), category
	}
	if cause := ctx.Err(); cause != nil {
		return backend(cause), 2
	}
	if verdict != nil {
		return verdict, 0
	}
	return nil, 0
}

// acquireMigrationLock 业务作用：在取池阶段原会话核实数据库、字符集与连接身份，并竞争SQLx相同锁域。
// 参数说明：
// - ctx：原取池及取锁阶段取消，不获得新预算。
// - session：唯一原生独占会话。
// 返回：服务端确认GET_LOCK为1才交付权威；未确认、取消或环境不成立均停止，不换连接。
func acquireMigrationLock(ctx context.Context, session *natx.Session) (migrationAuthority, error) {
	var a migrationAuthority
	var database sql.NullString
	var autocommit int
	var client, connection, results string
	if err := session.Scan("SELECT DATABASE(),CONNECTION_ID(),LOWER(HEX(1026731422*CRC32(DATABASE()))),@@autocommit,@@character_set_client,@@character_set_connection,@@character_set_results", nil, &database, &a.connectionID, &a.lock, &autocommit, &client, &connection, &results); err != nil {
		return a, err
	}
	if !database.Valid || database.String == "" || a.connectionID <= 0 || a.lock == "" || autocommit != 1 || client != "utf8mb4" || connection != "utf8mb4" || results != "utf8mb4" {
		// 隐式事务或字符转换会改变DDL记录及锁域证据，环境未确认前不取得控制权。
		return a, ErrAuthority
	}
	a.database = database.String
	for {
		if err := ctx.Err(); err != nil {
			return a, err
		}
		var acquired sql.NullInt64
		if err := session.Scan("SELECT GET_LOCK(?,0)", []any{a.lock}, &acquired); err != nil {
			return a, err
		}
		if !acquired.Valid || acquired.Int64 != 0 && acquired.Int64 != 1 {
			return a, ErrAuthority
		}
		if acquired.Int64 == 1 {
			return a, nil
		}
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return a, ctx.Err()
		case <-timer.C:
		}
	}
}

// checkAuthority 业务作用：执行和发布历史前复验同一数据库、物理连接及会话锁，失去权威立即停止。
// 参数说明：
// - scan：原Session或其结构化事务的同步单行读取能力。
// - a：本轮已确认的锁及目标身份。
// 返回：原连接仍持锁、数据库未变且autocommit保持1才nil；拒绝不重取锁或切换来源。
func checkAuthority(scan func(string, []any, ...any) error, a migrationAuthority) error {
	var database sql.NullString
	var owner sql.NullInt64
	var autocommit int
	var connectionID int64
	if err := scan("SELECT DATABASE(),IS_USED_LOCK(?)=CONNECTION_ID(),@@autocommit,CONNECTION_ID()", []any{a.lock}, &database, &owner, &autocommit, &connectionID); err != nil {
		return err
	}
	if !database.Valid || database.String != a.database || !owner.Valid || owner.Int64 != 1 || autocommit != 1 || connectionID != a.connectionID {
		// 缺少原锁或连接证据时不能把已经执行的SQL标成成功，也不能用重新取锁掩盖中间失权。
		return ErrAuthority
	}
	return nil
}

// applyScript 业务作用：让单份原SQL与必要历史使用原Session结构化事务，DDL部分提交仍保留dirty证据。
// 参数说明：
// - ctx：原父执行与日志任务元数据。
// - session：本轮仍持原会话锁的物理连接。
// - authority：原数据库及锁权威。
// - script：不可变版本、描述、原SQL和SHA384。
// - report：只在真实COMMIT确认后累计应用下界，后续观测失败不撤销该事实。
// 返回：事务、提交及elapsed记录确认才nil；任一步失败不重执SQL，DDL可能已经提交，报告与错误须共同检查。
func applyScript(ctx context.Context, session *natx.Session, authority migrationAuthority, script MigrationScript, report *core.MigrationReport) error {
	if err := checkAuthority(session.Scan, authority); err != nil {
		return err
	}
	m := script.state
	started := time.Now()
	err := session.Transaction(func(_ context.Context, tx *natx.SessionTransaction) error {
		if err := checkAuthority(tx.Scan, authority); err != nil {
			return err
		}
		result, err := tx.Exec("INSERT INTO _sqlx_migrations(version,description,success,checksum,execution_time) VALUES(?,?,FALSE,?,-1)", m.version, m.description, m.checksum[:])
		if err != nil {
			return err
		}
		if err := oneRow(result); err != nil {
			return err
		}
		// MySQL DDL可隐式提交此前dirty记录；保留原SQL整份执行，不拆分、补发或把回滚结果当作DDL已撤销。
		if _, err := tx.Exec(m.sql); err != nil {
			return err
		}
		if err := checkAuthority(tx.Scan, authority); err != nil {
			return err
		}
		// 只有原版本、摘要和未完成标记仍一致才发布success，脚本不能用改写catalog替代原执行证据。
		result, err = tx.Exec("UPDATE _sqlx_migrations SET success=TRUE WHERE version=? AND checksum=? AND success=FALSE AND execution_time=-1", m.version, m.checksum[:])
		if err != nil {
			return err
		}
		return oneRow(result)
	})
	if err != nil {
		return err
	}
	// 确认的提交必须先记账；elapsed写入、取消、解锁或物理关闭失败都不能把既成迁移重新称为回滚。
	report.Applied++
	elapsed := time.Since(started).Nanoseconds()
	if elapsed < 1 {
		elapsed = 1
	}
	if err := checkAuthority(session.Scan, authority); err != nil {
		return err
	}
	result, err := session.Exec("UPDATE _sqlx_migrations SET execution_time=? WHERE version=? AND checksum=? AND success=TRUE", elapsed, m.version, m.checksum[:])
	if err != nil {
		return err
	}
	if err := oneRow(result); err != nil {
		return err
	}
	gateLogger.InfoContext(ctx, "MySQL migration script committed", "operation", "script_committed", "confirmed_applied", report.Applied)
	return nil
}

// oneRow 业务作用：只接受原catalog单行写入凭据，防止未知行数被解释成已发布执行事实。
// 参数说明：
// - result：原同步驱动返回的必要历史写入凭据。
// 返回：明确影响1行才nil；缺凭据、读取失败或其它数量均拒绝，不格式化原失败。
func oneRow(result sql.Result) error {
	if result == nil {
		return ErrCatalog
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows != 1 {
		return ErrCatalog
	}
	return nil
}
