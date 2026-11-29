package nasaga_runtime

import (
	"context"
	"database/sql"
	"errors"

	"nasa/natx"
)

const (
	participantGatePending   = "PENDING"
	participantGateCancelled = "CANCELLED"
)

type participantExecuteSQL struct {
	schema                   string
	lock                     string
	insert                   string
	settleSQL                string
	insertCancelled          string
	recordCancel             string
	insertExternalCancel     string
	reserveExternalCancel    string
	settleExternalCancel     string
	insertHaltedCompensation string
	recordCompensation       string
	reserveCompensation      string
	settleCompensation       string
	insertHaltedResolution   string
	recordResolution         string
	settleForwardResolution  string
	settleCompResolution     string
}

type participantGateRow struct {
	found          bool
	forward        string
	cancel         string
	cancelID       sql.NullString
	compensation   string
	compensationID sql.NullString
	resolution     string
	resolutionID   sql.NullString
}

const mysqlParticipantGateSchema = `SELECT
    (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()
      AND table_name = 'saga_participant_step' AND engine = 'InnoDB'),
    (SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index SEPARATOR ',') FROM information_schema.statistics
      WHERE table_schema = DATABASE() AND table_name = 'saga_participant_step' AND index_name = 'PRIMARY'),
    (SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index SEPARATOR ',') FROM information_schema.statistics
      WHERE table_schema = DATABASE() AND table_name = 'saga_participant_step'
        AND index_name = 'uk_execute_effect' AND non_unique = 0),
    (SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = 'saga_participant_step'
      AND column_name = 'definition_digest' AND column_type = 'char(64)' AND is_nullable = 'NO')`

const pgParticipantGateSchema = `SELECT
    (SELECT COUNT(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = current_schema() AND c.relname = 'saga_participant_step' AND c.relkind = 'r' AND c.relpersistence = 'p'),
    (SELECT string_agg(k.column_name::text, ',' ORDER BY k.ordinal_position) FROM information_schema.key_column_usage k
      JOIN information_schema.table_constraints t ON t.constraint_catalog = k.constraint_catalog
        AND t.constraint_schema = k.constraint_schema AND t.constraint_name = k.constraint_name AND t.table_name = k.table_name
      WHERE k.table_schema = current_schema() AND k.table_name = 'saga_participant_step'
        AND t.constraint_type = 'PRIMARY KEY' AND t.is_deferrable = 'NO'),
    (SELECT string_agg(k.column_name::text, ',' ORDER BY k.ordinal_position) FROM information_schema.key_column_usage k
      JOIN information_schema.table_constraints t ON t.constraint_catalog = k.constraint_catalog
        AND t.constraint_schema = k.constraint_schema AND t.constraint_name = k.constraint_name AND t.table_name = k.table_name
      WHERE k.table_schema = current_schema() AND k.table_name = 'saga_participant_step'
        AND t.constraint_name = 'saga_participant_execute_effect' AND t.constraint_type = 'UNIQUE' AND t.is_deferrable = 'NO'),
    (SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'saga_participant_step'
      AND column_name = 'definition_digest' AND data_type = 'character' AND character_maximum_length = 64 AND is_nullable = 'NO')`

const participantGateSelect = `SELECT saga_id, step_name, tenant_id, workflow_name, definition_version,
    definition_digest, forward_status, execute_effect_id, cancel_status, cancel_effect_id,
    compensation_status, compensate_effect_id, resolution_status, resolve_effect_id FROM saga_participant_step`

const participantGateInsert = `INSERT INTO saga_participant_step (saga_id, step_name, tenant_id, workflow_name,
    definition_version, definition_digest, forward_status, cancel_status, compensation_status, resolution_status, execute_effect_id)`

const participantCancelInsert = `INSERT INTO saga_participant_step (saga_id, step_name, tenant_id, workflow_name,
    definition_version, definition_digest, forward_status, cancel_status, compensation_status, resolution_status, execute_effect_id, cancel_effect_id)`

const participantCompensationInsert = `INSERT INTO saga_participant_step (saga_id, step_name, tenant_id, workflow_name,
    definition_version, definition_digest, forward_status, cancel_status, compensation_status, resolution_status, execute_effect_id, compensate_effect_id)`

const participantResolutionInsert = `INSERT INTO saga_participant_step (saga_id, step_name, tenant_id, workflow_name,
    definition_version, definition_digest, forward_status, cancel_status, compensation_status, resolution_status, execute_effect_id, resolve_effect_id)`

// participantExecuteQueries 业务作用：为固定原 SQL 来源选择与原参与方数据表对应的锁和提交语句。
// 参数说明：
// - driver：数据源验证后冻结的实际驱动类型。
// 返回：原生 MySQL 或 PostgreSQL 语句。其它驱动不取得正向执行资格。
func participantExecuteQueries(driver string) (participantExecuteSQL, error) {
	switch driver {
	case "github.com/go-sql-driver/mysql.MySQLDriver":
		return participantExecuteSQL{
			schema: mysqlParticipantGateSchema,
			lock:   participantGateSelect + " WHERE saga_id = ? AND step_name = ? FOR UPDATE",
			insert: participantGateInsert + " VALUES (?, ?, ?, ?, ?, ?, 'PENDING', 'NONE', 'NONE', 'NONE', ?)",
			settleSQL: `UPDATE saga_participant_step SET forward_status = ?
                WHERE saga_id = ? AND step_name = ? AND forward_status = 'PENDING'`,
			insertCancelled: participantCancelInsert + " VALUES (?, ?, ?, ?, ?, ?, 'CANCELLED', 'CONFIRMED', 'NONE', 'NONE', ?, ?)",
			recordCancel: `UPDATE saga_participant_step SET cancel_status = ?, cancel_effect_id = ?
                WHERE saga_id = ? AND step_name = ? AND cancel_status = 'NONE' AND cancel_effect_id IS NULL`,
			insertExternalCancel: participantCancelInsert + " VALUES (?, ?, ?, ?, ?, ?, 'PENDING', 'NONE', 'NONE', 'NONE', ?, ?)",
			reserveExternalCancel: `UPDATE saga_participant_step SET cancel_effect_id = ?
                WHERE saga_id = ? AND step_name = ? AND cancel_status = 'NONE' AND cancel_effect_id IS NULL`,
			settleExternalCancel: `UPDATE saga_participant_step SET forward_status = ?, cancel_status = ?
                WHERE saga_id = ? AND step_name = ? AND cancel_effect_id = ? AND cancel_status = 'NONE'
                AND forward_status IN ('PENDING', 'UNKNOWN', 'TIMED_OUT')`,
			insertHaltedCompensation: participantCompensationInsert + " VALUES (?, ?, ?, ?, ?, ?, 'HALTED', 'NONE', 'HALTED', 'NONE', ?, ?)",
			recordCompensation: `UPDATE saga_participant_step SET compensation_status = 'HALTED', compensate_effect_id = ?
                WHERE saga_id = ? AND step_name = ? AND compensation_status = 'NONE'`,
			reserveCompensation: `UPDATE saga_participant_step SET compensation_status = 'PENDING', compensate_effect_id = ?, resolution_status = 'NONE'
                WHERE saga_id = ? AND step_name = ? AND forward_status = 'SUCCEEDED' AND compensation_status IN ('NONE', 'HALTED')`,
			settleCompensation: `UPDATE saga_participant_step SET compensation_status = ?
                WHERE saga_id = ? AND step_name = ? AND compensate_effect_id = ? AND compensation_status = 'PENDING'`,
			insertHaltedResolution: participantResolutionInsert + " VALUES (?, ?, ?, ?, ?, ?, 'HALTED', 'NONE', 'NONE', 'HALTED', ?, ?)",
			recordResolution: `UPDATE saga_participant_step SET resolution_status = ?, resolve_effect_id = ?
                WHERE saga_id = ? AND step_name = ?`,
			settleForwardResolution: `UPDATE saga_participant_step SET resolution_status = ?, forward_status = COALESCE(?, forward_status),
                cancel_status = CASE WHEN cancel_status = 'RESOLUTION_PENDING' AND ? THEN 'ALREADY_TERMINAL' ELSE cancel_status END
                WHERE saga_id = ? AND step_name = ? AND resolve_effect_id = ? AND forward_status = 'UNKNOWN' AND resolution_status = 'PENDING'`,
			settleCompResolution: `UPDATE saga_participant_step SET resolution_status = ?, compensation_status = COALESCE(?, compensation_status)
                WHERE saga_id = ? AND step_name = ? AND resolve_effect_id = ? AND compensate_effect_id = ?
                AND compensation_status = 'UNKNOWN' AND resolution_status = 'PENDING'`,
		}, nil
	case "github.com/lib/pq.Driver", "github.com/jackc/pgx/v5/stdlib.Driver":
		return participantExecuteSQL{
			schema: pgParticipantGateSchema,
			lock:   participantGateSelect + " WHERE saga_id = $1 AND step_name = $2 FOR UPDATE",
			insert: participantGateInsert + " VALUES ($1, $2, $3, $4, $5, $6, 'PENDING', 'NONE', 'NONE', 'NONE', $7)",
			settleSQL: `UPDATE saga_participant_step SET forward_status = $1, updated_at = clock_timestamp()
                WHERE saga_id = $2 AND step_name = $3 AND forward_status = 'PENDING'`,
			insertCancelled: participantCancelInsert + " VALUES ($1, $2, $3, $4, $5, $6, 'CANCELLED', 'CONFIRMED', 'NONE', 'NONE', $7, $8)",
			recordCancel: `UPDATE saga_participant_step SET cancel_status = $1, cancel_effect_id = $2, updated_at = clock_timestamp()
                WHERE saga_id = $3 AND step_name = $4 AND cancel_status = 'NONE' AND cancel_effect_id IS NULL`,
			insertExternalCancel: participantCancelInsert + " VALUES ($1, $2, $3, $4, $5, $6, 'PENDING', 'NONE', 'NONE', 'NONE', $7, $8)",
			reserveExternalCancel: `UPDATE saga_participant_step SET cancel_effect_id = $1, updated_at = clock_timestamp()
                WHERE saga_id = $2 AND step_name = $3 AND cancel_status = 'NONE' AND cancel_effect_id IS NULL`,
			settleExternalCancel: `UPDATE saga_participant_step SET forward_status = $1, cancel_status = $2, updated_at = clock_timestamp()
                WHERE saga_id = $3 AND step_name = $4 AND cancel_effect_id = $5 AND cancel_status = 'NONE'
                AND forward_status IN ('PENDING', 'UNKNOWN', 'TIMED_OUT')`,
			insertHaltedCompensation: participantCompensationInsert + " VALUES ($1, $2, $3, $4, $5, $6, 'HALTED', 'NONE', 'HALTED', 'NONE', $7, $8)",
			recordCompensation: `UPDATE saga_participant_step SET compensation_status = 'HALTED', compensate_effect_id = $1, updated_at = clock_timestamp()
                WHERE saga_id = $2 AND step_name = $3 AND compensation_status = 'NONE'`,
			reserveCompensation: `UPDATE saga_participant_step SET compensation_status = 'PENDING', compensate_effect_id = $1,
                resolution_status = 'NONE', updated_at = clock_timestamp()
                WHERE saga_id = $2 AND step_name = $3 AND forward_status = 'SUCCEEDED' AND compensation_status IN ('NONE', 'HALTED')`,
			settleCompensation: `UPDATE saga_participant_step SET compensation_status = $1, updated_at = clock_timestamp()
                WHERE saga_id = $2 AND step_name = $3 AND compensate_effect_id = $4 AND compensation_status = 'PENDING'`,
			insertHaltedResolution: participantResolutionInsert + " VALUES ($1, $2, $3, $4, $5, $6, 'HALTED', 'NONE', 'NONE', 'HALTED', $7, $8)",
			recordResolution: `UPDATE saga_participant_step SET resolution_status = $1, resolve_effect_id = $2, updated_at = clock_timestamp()
                WHERE saga_id = $3 AND step_name = $4`,
			settleForwardResolution: `UPDATE saga_participant_step SET resolution_status = $1, forward_status = COALESCE($2, forward_status),
                cancel_status = CASE WHEN cancel_status = 'RESOLUTION_PENDING' AND $3 THEN 'ALREADY_TERMINAL' ELSE cancel_status END,
                updated_at = clock_timestamp()
                WHERE saga_id = $4 AND step_name = $5 AND resolve_effect_id = $6 AND forward_status = 'UNKNOWN' AND resolution_status = 'PENDING'`,
			settleCompResolution: `UPDATE saga_participant_step SET resolution_status = $1, compensation_status = COALESCE($2, compensation_status),
                updated_at = clock_timestamp()
                WHERE saga_id = $3 AND step_name = $4 AND resolve_effect_id = $5 AND compensate_effect_id = $6
                AND compensation_status = 'UNKNOWN' AND resolution_status = 'PENDING'`,
		}, nil
	default:
		return participantExecuteSQL{}, ErrParticipantExecutionConfig
	}
}

// verify 业务作用：启动时证明持久表、步骤主键、正向效果唯一键以及定义摘要门禁具备运行条件。
// 参数说明：
// - ctx：独立启动事务的期限。
// - conn：已取得的本参与方固定来源连接。
// 返回：结构可用于持久串行化时成功；旧表缺少必要约束与关键字段时拒绝。
func (q participantExecuteSQL) verify(ctx context.Context, conn natx.DBTX) error {
	var tables, digests int
	var primary, effect sql.NullString
	err := conn.QueryRowContext(ctx, q.schema).Scan(&tables, &primary, &effect, &digests)
	if err != nil || tables != 1 || !primary.Valid || primary.String != "saga_id,step_name" ||
		!effect.Valid || effect.String != "execute_effect_id" || digests != 1 {
		return ErrParticipantExecutionConfig
	}
	// 准备时同时检查运行期将读写的全部状态列，半完成迁移不能走到首次业务命令才暴露。
	var status string
	err = conn.QueryRowContext(ctx, `SELECT CONCAT(saga_id, step_name, tenant_id, workflow_name, definition_version,
        definition_digest, forward_status, cancel_status, compensation_status, resolution_status,
        execute_effect_id, cancel_effect_id, compensate_effect_id, resolve_effect_id)
        FROM saga_participant_step WHERE 1 = 0`).Scan(&status)
	if !errors.Is(err, sql.ErrNoRows) {
		return ErrParticipantExecutionConfig
	}
	return nil
}

// admit 业务作用：在原本地事务锁定步骤，并区分新效果、取消保护和已提交的正向事实。
// 参数说明：
// - ctx：同源活跃事务上下文。
// - conn：Inbox、业务和 Outbox 共用的事务连接。
// - identity：原命令的已复验身份。
// 返回：新建未提交门禁时为 PENDING；已有终态或取消返回原持久状态；冲突、损坏或数据库失败拒绝。
func (q participantExecuteSQL) admit(ctx context.Context, conn natx.DBTX, identity ParticipantCommandIdentity) (string, error) {
	row, err := q.lockParticipantGate(ctx, conn, identity, identity.EffectID)
	if err != nil {
		return "", err
	}
	if !row.found {
		// 首次执行先建立未提交门禁。与另一副本竞争唯一键失败时回滚整个尝试，后续再核对持久事实。
		inserted, err := conn.ExecContext(ctx, q.insert, identity.SagaID, identity.Step, identity.Definition.TenantID,
			identity.Definition.Workflow, int64(identity.Definition.Version), identity.DefinitionDigest, identity.EffectID)
		if err != nil {
			return "", ErrParticipantExecutionUnavailable
		}
		rows, err := inserted.RowsAffected()
		if err != nil || rows != 1 {
			return "", ErrParticipantExecutionUnavailable
		}
		return participantGatePending, nil
	}
	if row.forward != participantGateCancelled && !validParticipantResultOutcome(ParticipantExecute, ParticipantResultOutcome{Status: ParticipantResultStatus(row.forward)}) {
		// PENDING 只允许在原事务内存在，已提交 PENDING 或未知状态均表示该行不能证明业务事实。
		return "", ErrParticipantExecutionUnavailable
	}
	return row.forward, nil
}

// lockParticipantGate 业务作用：让各个已验证的参与方阶段锁住同一行与同一正向效果身份。
// 参数说明：
// - ctx：持有当前命令责任的原事务。
// - conn：借入的同源真实事务连接。
// - identity：已经复验的命令归因和步骤身份。
// - executeEffect：本地确定性派生的原步骤正向效果身份。
// 返回：已锁定的原行、确切不存在或失败。其它定义和效果的行不能成为当前命令证据。
func (q participantExecuteSQL) lockParticipantGate(ctx context.Context, conn natx.DBTX, identity ParticipantCommandIdentity, executeEffect string) (participantGateRow, error) {
	var stored ParticipantCommandIdentity
	var row participantGateRow
	err := conn.QueryRowContext(ctx, q.lock, identity.SagaID, identity.Step).Scan(
		&stored.SagaID, &stored.Step, &stored.Definition.TenantID, &stored.Definition.Workflow, &stored.Definition.Version,
		&stored.DefinitionDigest, &row.forward, &stored.EffectID, &row.cancel, &row.cancelID,
		&row.compensation, &row.compensationID,
		&row.resolution, &row.resolutionID,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return participantGateRow{}, nil
	}
	if err != nil {
		return participantGateRow{}, ErrParticipantExecutionUnavailable
	}
	if stored.SagaID != identity.SagaID || stored.Step != identity.Step || stored.Definition != identity.Definition ||
		stored.DefinitionDigest != identity.DefinitionDigest || stored.EffectID != executeEffect {
		// 旧行归属不同定义或业务效果时绝不能用它授予执行或复用终态。
		return participantGateRow{}, ErrParticipantExecutionContract
	}
	row.found = true
	return row, nil
}

// settle 业务作用：在同一事务内把新建步骤门禁推进为实际业务终态。
// 参数说明：
// - ctx：原业务事务上下文。
// - conn：原步骤的锁仍由此事务持有。
// - identity：已经验证且刚取得正向执行资格的命令身份。
// - status：业务正文产生的封闭正向结果。
// 返回：唯一未提交行推进时成功；缺失原门禁或 SQL 失败时撤销该次事务责任。
func (q participantExecuteSQL) settle(ctx context.Context, conn natx.DBTX, identity ParticipantCommandIdentity, status ParticipantResultStatus) error {
	// 仅持有本次新门禁的事务可以发布状态，更新失败将连同业务与 Inbox 一起回滚。
	return confirmParticipantGateWrite(ctx, conn, q.settleSQL, status, identity.SagaID, identity.Step)
}

// confirmParticipantGateWrite 业务作用：在持有步骤责任的事务内确认唯一门禁写入。
// 参数说明：
// - ctx：正在处理命令的同源事务。
// - conn：拥有实际步骤责任的原连接。
// - statement：当前驱动固定的门禁写入语句。
// - args：已复验的步骤身份与裁决字段。
// 返回：明确影响一行时成功；其它结果由阶段入口回滚整个命令事务。
func confirmParticipantGateWrite(ctx context.Context, conn natx.DBTX, statement string, args ...any) error {
	updated, err := conn.ExecContext(ctx, statement, args...)
	if err != nil {
		return ErrParticipantExecutionUnavailable
	}
	rows, err := updated.RowsAffected()
	if err != nil || rows != 1 {
		return ErrParticipantExecutionUnavailable
	}
	return nil
}
