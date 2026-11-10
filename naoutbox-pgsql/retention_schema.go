package naoutbox_pgsql

import (
	"context"
	"database/sql"
	"strings"

	"nasa/natx"
)

// DeadDisposalSchema由宿主显式迁移，处置事实必须与源死信删除共用原fenced事务。
const DeadDisposalSchema = `CREATE TABLE public.outbox_dead_disposal (
 event_id TEXT COLLATE "C" PRIMARY KEY CHECK(octet_length(event_id) BETWEEN 1 AND 128),
 approval TEXT COLLATE "C" NOT NULL CHECK(octet_length(approval) BETWEEN 1 AND 128),
 receipt_event_id TEXT COLLATE "C" NOT NULL CHECK(octet_length(receipt_event_id) BETWEEN 1 AND 128),
 disposed_at_ms BIGINT NOT NULL DEFAULT(FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT) CHECK(disposed_at_ms>=0)
)`

// validateRetentionSchema 业务作用：核对终态索引与永久精确处置表，拒绝被过滤、继承或延迟唯一性分裂的治理事实。
// 参数说明：
// - ctx：原准备期限。
// - conn：固定来源的原事务连接。
// - dead：是否开放死信处置，需要完整处置表。
// 返回：活动结构满足共同提交与候选读取合同才nil；不补建表、索引或隐式改变历史数据。
func validateRetentionSchema(ctx context.Context, conn natx.DBTX, dead bool) error {
	indexes, err := conn.QueryContext(ctx, `SELECT c.relname,i.indisvalid,i.indisready,i.indnkeyatts,i.indnatts,i.indexprs IS NULL,am.amname,
 a.attname,b.attname,pg_catalog.pg_get_expr(i.indpred,i.indrelid)
 FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid=i.indexrelid JOIN pg_catalog.pg_am am ON am.oid=c.relam
 LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[0]
 LEFT JOIN pg_catalog.pg_attribute b ON b.attrelid=i.indrelid AND b.attnum=i.indkey[1]
 WHERE i.indrelid='public.outbox_event'::regclass AND c.relname IN ('outbox_retention_dispatched_idx','outbox_retention_dead_idx')`)
	if err != nil {
		return err
	}
	seen := make(map[string]bool, 2)
	for indexes.Next() {
		var name, method, first, second string
		var valid, ready, plain bool
		var keyFields, allFields int
		var predicate sql.NullString
		if err := indexes.Scan(&name, &valid, &ready, &keyFields, &allFields, &plain, &method, &first, &second, &predicate); err != nil {
			return closeRows(indexes, err)
		}
		if seen[name] || !valid || !ready || !plain || method != "btree" || keyFields != 2 || allFields != 2 || second != "id" || !predicate.Valid {
			return closeRows(indexes, ErrSchema)
		}
		condition := strings.NewReplacer("(", "", ")", "", " ", "", "\n", "", "\t", "").Replace(predicate.String)
		if name == "outbox_retention_dispatched_idx" {
			if first != "dispatched_at_ms" || condition != "dispatchedANDNOTdead" {
				return closeRows(indexes, ErrSchema)
			}
		} else if name == "outbox_retention_dead_idx" {
			if first != "dead_at_ms" || condition != "dead" && condition != "deadANDNOTdispatched" {
				return closeRows(indexes, ErrSchema)
			}
		} else {
			return closeRows(indexes, ErrSchema)
		}
		seen[name] = true
	}
	if err := closeRows(indexes, indexes.Err()); err != nil {
		return err
	}
	if len(seen) != 2 {
		return ErrSchema
	}
	if !dead {
		return nil
	}
	var kind, persistence string
	var rls, forced, inherited bool
	if err := conn.QueryRowContext(ctx, `SELECT c.relkind,c.relpersistence,c.relrowsecurity,c.relforcerowsecurity,
 EXISTS(SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhparent=c.oid OR i.inhrelid=c.oid)
 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relname='outbox_dead_disposal'`).Scan(&kind, &persistence, &rls, &forced, &inherited); err != nil {
		return err
	}
	// RLS、继承或非永久处置表无法提供共同可见的事实，不能把局部可见性当作原子审计。
	if kind != "r" || persistence != "p" || rls || forced || inherited {
		return ErrSchema
	}
	rows, err := conn.QueryContext(ctx, `SELECT a.attname,a.atttypid::BIGINT,a.attnotnull,COALESCE(c.collname,''),COALESCE(n.nspname,''),a.attidentity,a.attgenerated
 FROM pg_catalog.pg_attribute a LEFT JOIN pg_catalog.pg_collation c ON c.oid=a.attcollation LEFT JOIN pg_catalog.pg_namespace n ON n.oid=c.collnamespace
 WHERE a.attrelid='public.outbox_dead_disposal'::regclass AND a.attnum>0 AND NOT a.attisdropped`)
	if err != nil {
		return err
	}
	expected := map[string]int64{
		"event_id":         25,
		"approval":         25,
		"receipt_event_id": 25,
		"disposed_at_ms":   20,
	}
	for rows.Next() {
		var name, collation, namespace, identity, generated string
		var oid int64
		var required bool
		if err := rows.Scan(&name, &oid, &required, &collation, &namespace, &identity, &generated); err != nil {
			return closeRows(rows, err)
		}
		if expected[name] != oid || !required || identity != "" || generated != "" || oid == 25 && (collation != "C" || namespace != "pg_catalog") {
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
	// 处置身份必须由完整即时主键统一裁决，延迟或局部唯一性无法与本批删除形成共同审计事实。
	keys, err := conn.QueryContext(ctx, `SELECT i.indisprimary,i.indisvalid,i.indisunique,i.indnkeyatts,i.indnatts,i.indpred IS NULL,i.indexprs IS NULL,a.attname,i.indimmediate
 FROM pg_catalog.pg_index i LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[0]
 WHERE i.indrelid='public.outbox_dead_disposal'::regclass AND i.indisunique`)
	if err != nil {
		return err
	}
	primary := false
	for keys.Next() {
		var isPrimary, valid, unique, whole, plain, immediate bool
		var keyFields, allFields int
		var name string
		if err := keys.Scan(&isPrimary, &valid, &unique, &keyFields, &allFields, &whole, &plain, &name, &immediate); err != nil {
			return closeRows(keys, err)
		}
		if primary || !isPrimary || !valid || !unique || !whole || !plain || !immediate || name != "event_id" || keyFields != 1 || allFields != 1 {
			return closeRows(keys, ErrSchema)
		}
		primary = true
	}
	if err := closeRows(keys, keys.Err()); err != nil {
		return err
	}
	if !primary {
		return ErrSchema
	}
	return nil
}
