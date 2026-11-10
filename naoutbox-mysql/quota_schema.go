package naoutbox_mysql

import (
	"context"
	"database/sql"

	"nasa/naoutbox-core"
	"nasa/natx"
)

// TenantQuotaSchema由宿主显式迁移执行；精确租户身份要求MySQL的utf8mb4_0900_bin排序规则。
const TenantQuotaSchema = `CREATE TABLE outbox_tenant_quota (
 tenant_id VARCHAR(256) COLLATE utf8mb4_0900_bin NOT NULL,
 in_flight BIGINT UNSIGNED NOT NULL DEFAULT 0,
 initialized TINYINT NOT NULL DEFAULT 0,
 updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
 PRIMARY KEY (tenant_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin`

// TenantQuotaEventMigration由宿主在统一记账部署前执行，保留合法租户尾空格的精确身份。
const TenantQuotaEventMigration = `ALTER TABLE outbox_event MODIFY tenant VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL DEFAULT 'system'`

const readQuotaRows = `SELECT tenant_id,in_flight,initialized FROM outbox_tenant_quota LIMIT 1025`

// validateQuotaSchema 业务作用：只读核对精确身份、无符号额度与原子账本结构，拒绝隐式排序合并或未初始化接流。
// 参数说明：
// - ctx：原准备期限。
// - conn：同源事务连接。
// - policy：已冻结的非空配额声明。
// - ready：接流时要求所有受限租户initialized=1；初始化入口允许缺行或0。
// 返回：结构、有限账本集合与初始化门禁全部成立时nil；不执行DDL或自动对账。
func validateQuotaSchema(ctx context.Context, conn natx.DBTX, policy *tenantQuotaPolicy, ready bool) error {
	var collation, engine string
	if err := conn.QueryRowContext(ctx, `SELECT COLLATION_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='outbox_event' AND COLUMN_NAME='tenant'`).Scan(&collation); err != nil {
		return err
	}
	// 旧_bin排序会合并尾空格，账本唯一键和事件计数必须共享不补空格的二进制身份。
	if collation != "utf8mb4_0900_bin" {
		return ErrSchema
	}
	if err := conn.QueryRowContext(ctx, `SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='outbox_tenant_quota'`).Scan(&engine); err != nil {
		return err
	}
	if engine != "InnoDB" {
		return ErrSchema
	}
	rows, err := conn.QueryContext(ctx, `SELECT COLUMN_NAME,COLUMN_TYPE,IS_NULLABLE,COALESCE(COLLATION_NAME,'') FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='outbox_tenant_quota'`)
	if err != nil {
		return err
	}
	expected := map[string]string{
		"tenant_id":   "varchar(256)",
		"in_flight":   "bigint unsigned",
		"initialized": "tinyint",
		"updated_at":  "timestamp(6)",
	}
	seen := 0
	for rows.Next() {
		var name, kind, nullable, actualCollation string
		if err := rows.Scan(&name, &kind, &nullable, &actualCollation); err != nil {
			return closeRows(rows, err)
		}
		if expected[name] != kind || nullable != "NO" || name == "tenant_id" && actualCollation != collation {
			return closeRows(rows, ErrSchema)
		}
		delete(expected, name)
		seen++
	}
	if err := closeRows(rows, rows.Err()); err != nil {
		return err
	}
	if seen != 4 || len(expected) != 0 {
		return ErrSchema
	}
	indexes, err := conn.QueryContext(ctx, `SELECT INDEX_NAME,NON_UNIQUE,SEQ_IN_INDEX,COLUMN_NAME,SUB_PART FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='outbox_tenant_quota' ORDER BY INDEX_NAME,SEQ_IN_INDEX`)
	if err != nil {
		return err
	}
	primary := 0
	for indexes.Next() {
		var name, column string
		var nonUnique, sequence int
		var prefix sql.NullInt64
		if err := indexes.Scan(&name, &nonUnique, &sequence, &column, &prefix); err != nil {
			return closeRows(indexes, err)
		}
		if nonUnique == 0 {
			if name != "PRIMARY" || column != "tenant_id" || sequence != 1 || prefix.Valid || primary != 0 {
				return closeRows(indexes, ErrSchema)
			}
			primary++
		}
	}
	if err := closeRows(indexes, indexes.Err()); err != nil {
		return err
	}
	if primary != 1 {
		return ErrSchema
	}
	rows, err = conn.QueryContext(ctx, readQuotaRows)
	if err != nil {
		return err
	}
	return closeRows(rows, validateQuotaRows(rows, policy, ready))
}

// validateQuotaRows 业务作用：审计有限账本集合，阻止不同配额声明的参与者静默混用。
// 参数说明：
// - rows：最多1025条的账本流，实际关闭由调用者承担。
// - policy：原完整非空声明。
// - ready：接流入口要求全部声明存在且已初始化。
// 返回：集合及状态相符时nil；陌生租户、负值、超界、缺失或未初始化接流拒绝。
func validateQuotaRows(rows *sql.Rows, policy *tenantQuotaPolicy, ready bool) error {
	seen := make(map[string]struct{}, len(policy.keys))
	for rows.Next() {
		var tenant string
		var usage uint64
		var initialized int
		if err := rows.Scan(&tenant, &usage, &initialized); err != nil {
			return err
		}
		_, configured, err := policy.quotas.LimitOf(tenant)
		if err != nil || !configured || initialized < 0 || initialized > 1 || ready && initialized != 1 {
			return ErrQuotaLedger
		}
		if _, duplicate := seen[tenant]; duplicate || len(seen) >= naoutbox_core.MaxTenantQuotas {
			return ErrQuotaLedger
		}
		seen[tenant] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	// 缺少任一受限租户的初始化证据时不开放写入或外部发布。
	if ready && len(seen) != len(policy.keys) {
		return ErrQuotaLedger
	}
	return nil
}
