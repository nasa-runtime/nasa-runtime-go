package nainbox_pgsql

import (
	"context"
	"database/sql"
	"errors"

	"nasa/natx"
)

// Schema由宿主迁移创建永久共享标记表，C排序保留精确身份，毫秒时刻来自同源数据库时钟。
const Schema = `CREATE TABLE public.inbox_message (
 consumer_name TEXT COLLATE "C" NOT NULL CHECK(octet_length(consumer_name) BETWEEN 1 AND 128),
 message_id TEXT COLLATE "C" NOT NULL CHECK(octet_length(message_id) BETWEEN 1 AND 190),
 processed_at_ms BIGINT NOT NULL DEFAULT(FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT) CHECK(processed_at_ms>=0),
 CONSTRAINT inbox_message_pkey PRIMARY KEY(consumer_name,message_id)
);
CREATE INDEX inbox_message_retention_idx ON public.inbox_message(consumer_name,processed_at_ms);`

// closeRows 业务作用：在同一事务继续动作前实际关闭元数据结果流，保留读取和关闭证据。
// 参数说明：
// - rows：当前原连接打开的结果流。
// - cause：原读取或结构拒绝原因。
// 返回：原失败及实际关闭失败共同保留，均成功才nil。
func closeRows(rows *sql.Rows, cause error) error {
	return errors.Join(cause, rows.Close())
}

// validateSchema 业务作用：只读证明精确标记比较和即时目标主键成立，隐藏或分裂的身份集合不能开放去重。
// 参数说明：
// - ctx：原准备事务预算。
// - conn：固定来源的同一事务连接。
// 返回：UTF8、永久普通表、完整三列及正确有效非延迟主键符合时nil，不执行DDL或完整审计DEFAULT、CHECK及触发器。
func validateSchema(ctx context.Context, conn natx.DBTX) error {
	for _, query := range []string{
		"SHOW server_encoding",
		"SHOW client_encoding",
	} {
		var encoding string
		if err := conn.QueryRowContext(ctx, query).Scan(&encoding); err != nil {
			return err
		}
		if encoding != "UTF8" {
			return ErrSchema
		}
	}
	var compatible bool
	if err := conn.QueryRowContext(ctx, `SELECT c.relkind='r' AND c.relpersistence='p' AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity
 AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhparent=c.oid OR i.inhrelid=c.oid)
 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
 WHERE n.nspname='public' AND c.relname='inbox_message'`).Scan(&compatible); err != nil {
		return err
	}
	if !compatible {
		// RLS或继承可能隐藏旧标记或分裂唯一集合，缺少完整证据时不能把原输入当作首次或重复。
		return ErrSchema
	}
	rows, err := conn.QueryContext(ctx, `SELECT a.attname,a.atttypid::BIGINT,a.attnotnull,COALESCE(col.collname,''),COALESCE(ns.nspname,''),a.attidentity,a.attgenerated
 FROM pg_catalog.pg_attribute a LEFT JOIN pg_catalog.pg_collation col ON col.oid=a.attcollation
 LEFT JOIN pg_catalog.pg_namespace ns ON ns.oid=col.collnamespace
 WHERE a.attrelid='public.inbox_message'::regclass AND a.attnum>0 AND NOT a.attisdropped`)
	if err != nil {
		return err
	}
	seen := make(map[string]bool, 3)
	for rows.Next() {
		var name, collation, namespace, identity, generated string
		var oid int64
		var required bool
		if err := rows.Scan(&name, &oid, &required, &collation, &namespace, &identity, &generated); err != nil {
			return closeRows(rows, err)
		}
		if seen[name] || len(seen) >= 3 || !required || identity != "" || generated != "" {
			return closeRows(rows, ErrSchema)
		}
		seen[name] = true
		switch name {
		case "consumer_name", "message_id":
			if oid != 25 || collation != "C" || namespace != "pg_catalog" {
				return closeRows(rows, ErrSchema)
			}
		case "processed_at_ms":
			if oid != 20 {
				return closeRows(rows, ErrSchema)
			}
		default:
			return closeRows(rows, ErrSchema)
		}
	}
	if err := closeRows(rows, rows.Err()); err != nil {
		return err
	}
	if len(seen) != 3 {
		return ErrSchema
	}
	err = conn.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_constraint c JOIN pg_catalog.pg_index i ON i.indexrelid=c.conindid
 JOIN pg_catalog.pg_class idx ON idx.oid=i.indexrelid JOIN pg_catalog.pg_am am ON am.oid=idx.relam
 WHERE c.conrelid='public.inbox_message'::regclass AND c.conname='inbox_message_pkey' AND c.contype='p'
 AND NOT c.condeferrable AND c.convalidated AND i.indisvalid AND i.indisready AND i.indislive AND i.indisunique
 AND i.indimmediate AND am.amname='btree' AND i.indoption[0]=0 AND i.indoption[1]=0
 AND NOT EXISTS(SELECT 1 FROM generate_series(0,1) AS k(n)
 LEFT JOIN pg_catalog.pg_attribute att ON att.attrelid=i.indrelid AND att.attnum=i.indkey[k.n]
 LEFT JOIN pg_catalog.pg_opclass op ON op.oid=i.indclass[k.n]
 WHERE att.attnum IS NULL OR op.oid IS NULL OR NOT op.opcdefault OR op.opcintype<>att.atttypid
 OR op.opcmethod<>idx.relam OR i.indcollation[k.n]<>att.attcollation)
 AND i.indnkeyatts=2 AND i.indnatts=2 AND c.conkey=ARRAY[
 (SELECT attnum FROM pg_catalog.pg_attribute WHERE attrelid=c.conrelid AND attname='consumer_name'),
 (SELECT attnum FROM pg_catalog.pg_attribute WHERE attrelid=c.conrelid AND attname='message_id')]::SMALLINT[])`).Scan(&compatible)
	if err != nil {
		return err
	}
	if !compatible {
		// ON CONFLICT不能借延迟或错误目标约束产生安全重复裁决，必须在接流前拒绝。
		return ErrSchema
	}
	return nil
}
