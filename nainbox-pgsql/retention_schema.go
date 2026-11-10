package nainbox_pgsql

import (
	"context"

	"nasa/natx"
)

const inboxRetentionScope = `SELECT pg_catalog.current_schema()='public'
 AND pg_catalog.to_regclass('inbox_message')='public.inbox_message'::regclass
 AND pg_catalog.current_setting('client_encoding')='UTF8'`

// validateInboxRetentionIndex 业务作用：清理接流前证明原会话使用public锁域，且固定标记表有可用的完整消费者与时刻索引。
// 参数说明：
// - ctx：原独立准备事务预算。
// - conn：已核对标记表结构的同源事务连接。
// 返回：无影子表且完整非唯一双列默认升序BTREE索引可用时nil；缺失或不一致拒绝，不执行DDL。
func validateInboxRetentionIndex(ctx context.Context, conn natx.DBTX) error {
	var compatible bool
	if err := conn.QueryRowContext(ctx, inboxRetentionScope).Scan(&compatible); err != nil {
		return err
	}
	if !compatible {
		// search_path中的其它schema或临时表不能让共享表删除脱离原命名空间的控制锁。
		return ErrSchema
	}
	err := conn.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_index i
 JOIN pg_catalog.pg_class idx ON idx.oid=i.indexrelid
 JOIN pg_catalog.pg_namespace ns ON ns.oid=idx.relnamespace
 JOIN pg_catalog.pg_am am ON am.oid=idx.relam
 WHERE i.indrelid='public.inbox_message'::regclass AND ns.nspname='public'
 AND idx.relname='inbox_message_retention_idx' AND am.amname='btree'
 AND i.indisvalid AND i.indisready AND i.indislive AND NOT i.indisunique
 AND i.indpred IS NULL AND i.indexprs IS NULL AND i.indnkeyatts=2 AND i.indnatts=2
 AND i.indoption[0]=0 AND i.indoption[1]=0
 AND i.indkey[0]=(SELECT attnum FROM pg_catalog.pg_attribute WHERE attrelid=i.indrelid AND attname='consumer_name')
 AND i.indkey[1]=(SELECT attnum FROM pg_catalog.pg_attribute WHERE attrelid=i.indrelid AND attname='processed_at_ms')
 AND NOT EXISTS(SELECT 1 FROM pg_catalog.generate_series(0,1) AS k(n)
 LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[k.n]
 LEFT JOIN pg_catalog.pg_opclass op ON op.oid=i.indclass[k.n]
 WHERE a.attnum IS NULL OR op.oid IS NULL OR NOT op.opcdefault OR op.opcintype<>a.atttypid
 OR op.opcmethod<>idx.relam OR i.indcollation[k.n]<>a.attcollation))`).Scan(&compatible)
	if err != nil {
		return err
	}
	if !compatible {
		return ErrSchema
	}
	return nil
}
