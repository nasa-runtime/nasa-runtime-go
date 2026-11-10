package naoutbox_pgsql

import (
	"context"
	"database/sql"

	"nasa/naoutbox-core"
	"nasa/natx"
)

// TenantQuotaSchema由宿主显式迁移创建，构造器只读验证固定public账本。
const TenantQuotaSchema = `CREATE TABLE public.outbox_tenant_quota (
 tenant_id TEXT COLLATE "C" PRIMARY KEY CHECK(octet_length(tenant_id) BETWEEN 1 AND 256),
 in_flight BIGINT NOT NULL DEFAULT 0 CHECK(in_flight>=0),
 initialized BOOLEAN NOT NULL DEFAULT FALSE,
 updated_at_ms BIGINT NOT NULL DEFAULT(FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT) CHECK(updated_at_ms>=0)
)`

const readQuotaRows = `SELECT CASE WHEN octet_length(tenant_id) BETWEEN 1 AND 256 THEN tenant_id ELSE NULL END,in_flight,initialized FROM public.outbox_tenant_quota LIMIT 1025`

// validateQuotaSchema 业务作用：在接流前核对永久精确账本、完整唯一身份及有限初始化集合，拒绝被RLS隐藏的记账事实。
// 参数说明：
// - ctx：原准备期限。
// - conn：固定来源的原事务连接。
// - policy：原非空有界声明。
// - ready：接流要求全部受限租户已初始化，维护入口允许缺行或未初始化。
// 返回：结构与持久集合一致时nil；不隐式DDL或对账，不审计全部CHECK、DEFAULT与触发器。
func validateQuotaSchema(ctx context.Context, conn natx.DBTX, policy *tenantQuotaPolicy, ready bool) error {
	var kind, persistence string
	var rls, forced, inherited bool
	if err := conn.QueryRowContext(ctx, `SELECT c.relkind,c.relpersistence,c.relrowsecurity,c.relforcerowsecurity,
 EXISTS(SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhparent=c.oid OR i.inhrelid=c.oid)
 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relname='outbox_tenant_quota'`).Scan(&kind, &persistence, &rls, &forced, &inherited); err != nil {
		return err
	}
	// 非永久表、继承或行级过滤无法提供全局共同账本，不得据其可见子集开放记账。
	if kind != "r" || persistence != "p" || rls || forced || inherited {
		return ErrSchema
	}
	rows, err := conn.QueryContext(ctx, `SELECT a.attname,a.atttypid::BIGINT,a.attnotnull,COALESCE(c.collname,''),COALESCE(n.nspname,''),a.attidentity,a.attgenerated
 FROM pg_catalog.pg_attribute a LEFT JOIN pg_catalog.pg_collation c ON c.oid=a.attcollation LEFT JOIN pg_catalog.pg_namespace n ON n.oid=c.collnamespace
 WHERE a.attrelid='public.outbox_tenant_quota'::regclass AND a.attnum>0 AND NOT a.attisdropped`)
	if err != nil {
		return err
	}
	expected := map[string]int64{
		"tenant_id":     25,
		"in_flight":     20,
		"initialized":   16,
		"updated_at_ms": 20,
	}
	for rows.Next() {
		var name, collation, namespace, identity, generated string
		var oid int64
		var required bool
		if err := rows.Scan(&name, &oid, &required, &collation, &namespace, &identity, &generated); err != nil {
			return closeRows(rows, err)
		}
		if expected[name] != oid || !required || identity != "" || generated != "" || name == "tenant_id" && (collation != "C" || namespace != "pg_catalog") {
			return closeRows(rows, ErrSchema)
		}
		delete(expected, name)
	}
	if err := closeRows(rows, rows.Err()); err != nil {
		return err
	}
	if len(expected) != 0 {
		return ErrSchema
	}
	keys, err := conn.QueryContext(ctx, `SELECT i.indisprimary,i.indisvalid,i.indisunique,i.indnkeyatts,i.indnatts,i.indpred IS NULL,i.indexprs IS NULL,a.attname,i.indimmediate
 FROM pg_catalog.pg_index i LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[0]
 WHERE i.indrelid='public.outbox_tenant_quota'::regclass AND i.indisunique`)
	if err != nil {
		return err
	}
	seen := 0
	for keys.Next() {
		var primary, valid, unique, whole, plain, immediate bool
		var keyFields, allFields int
		var name string
		if err := keys.Scan(&primary, &valid, &unique, &keyFields, &allFields, &whole, &plain, &name, &immediate); err != nil {
			return closeRows(keys, err)
		}
		if seen != 0 || !primary || !valid || !unique || keyFields != 1 || allFields != 1 || !whole || !plain || name != "tenant_id" || !immediate {
			return closeRows(keys, ErrSchema)
		}
		seen++
	}
	if err := closeRows(keys, keys.Err()); err != nil {
		return err
	}
	if seen != 1 {
		return ErrSchema
	}
	rows, err = conn.QueryContext(ctx, readQuotaRows)
	if err != nil {
		return err
	}
	return closeRows(rows, validateQuotaRows(rows, policy, ready))
}

// validateQuotaRows 业务作用：审计有界初始化集合及非负BIGINT额度，不允许陌生租户或超限结果隐藏模式冲突。
// 参数说明：
// - rows：原调用者负责实际关闭的最多1025条流。
// - policy：原冻结非空声明。
// - ready：是否要求全部声明存在并initialized。
// 返回：集合与状态相符时nil；超限、损坏、缺失或未初始化接流拒绝，不保留无界身份。
func validateQuotaRows(rows *sql.Rows, policy *tenantQuotaPolicy, ready bool) error {
	seen := make(map[string]struct{}, len(policy.keys))
	for rows.Next() {
		var tenant string
		var usage int64
		var initialized bool
		if err := rows.Scan(&tenant, &usage, &initialized); err != nil {
			return err
		}
		_, configured, err := policy.quotas.LimitOf(tenant)
		if err != nil || !configured || usage < 0 || ready && !initialized {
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
	// 初始化证据必须覆盖全部受限租户，不能把缺失账本解释为无限额。
	if ready && len(seen) != len(policy.keys) {
		return ErrQuotaLedger
	}
	return nil
}
