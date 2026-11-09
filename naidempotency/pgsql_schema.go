package naidempotency

import (
	"context"

	"nasa/natx"
)

// PostgreSQLSchema由宿主迁移执行，固定public共享协议表及C身份排序，不依赖会话search_path。
const PostgreSQLSchema = `CREATE TABLE public.idempotency_record_v2 (
 tenant TEXT COLLATE "C" NOT NULL CHECK (octet_length(tenant) BETWEEN 1 AND 128),
 subject TEXT COLLATE "C" NOT NULL CHECK (octet_length(subject) BETWEEN 1 AND 190),
 route_id TEXT COLLATE "C" NOT NULL CHECK (octet_length(route_id) BETWEEN 1 AND 190),
 client_key TEXT COLLATE "C" NOT NULL CHECK (octet_length(client_key) BETWEEN 1 AND 190),
 fingerprint BYTEA NOT NULL CHECK (octet_length(fingerprint) = 32),
 lease BYTEA NOT NULL CHECK (octet_length(lease) = 16),
 generation BIGINT NOT NULL DEFAULT 1 CHECK (generation > 0),
 state SMALLINT NOT NULL CHECK (state IN (0, 1)),
 status INTEGER CHECK (status BETWEEN 100 AND 599),
 body BYTEA,
 headers BYTEA,
 lease_expires_at_ms BIGINT NOT NULL CHECK (lease_expires_at_ms >= 0),
 created_at_ms BIGINT NOT NULL CHECK (created_at_ms >= 0),
 updated_at_ms BIGINT NOT NULL CHECK (updated_at_ms >= 0),
 CONSTRAINT idempotency_record_v2_pkey PRIMARY KEY (tenant, subject, route_id, client_key)
)`

const postgresEpoch = `FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT`

const postgresInsert = `INSERT INTO public.idempotency_record_v2
 (tenant,subject,route_id,client_key,fingerprint,lease,generation,state,status,body,headers,lease_expires_at_ms,created_at_ms,updated_at_ms)
 VALUES ($1,$2,$3,$4,$5,$6,1,0,NULL,NULL,NULL,` + postgresEpoch + `+300000,` + postgresEpoch + `,` + postgresEpoch + `)
 ON CONFLICT ON CONSTRAINT idempotency_record_v2_pkey DO NOTHING`

const postgresTakeover = `UPDATE public.idempotency_record_v2 SET fingerprint=$1,lease=$2,
 generation=generation+1,lease_expires_at_ms=` + postgresEpoch + `+300000,updated_at_ms=` + postgresEpoch + `,
 status=NULL,body=NULL,headers=NULL
 WHERE tenant=$3 AND subject=$4 AND route_id=$5 AND client_key=$6
 AND state=0 AND fingerprint=$1 AND generation>0 AND octet_length(lease)=16 AND lease_expires_at_ms<` + postgresEpoch

const postgresComplete = `UPDATE public.idempotency_record_v2 SET state=1,status=$1,body=$2,headers=$3,updated_at_ms=` + postgresEpoch + `
 WHERE tenant=$4 AND subject=$5 AND route_id=$6 AND client_key=$7 AND state=0 AND fingerprint=$8 AND lease=$9 AND generation>0`

const postgresAbort = `DELETE FROM public.idempotency_record_v2 WHERE tenant=$1 AND subject=$2 AND route_id=$3 AND client_key=$4
 AND state=0 AND fingerprint=$5 AND lease=$6 AND generation>0`

const postgresExisting = `SELECT state,fingerprint,generation,octet_length(lease),status,octet_length(body),octet_length(headers),
 CASE WHEN octet_length(body)<=$1 THEN body ELSE NULL END,
 CASE WHEN octet_length(headers)<=$2 THEN headers ELSE NULL END
 FROM public.idempotency_record_v2 WHERE tenant=$3 AND subject=$4 AND route_id=$5 AND client_key=$6 FOR UPDATE`

// validatePostgreSQLSchema 业务作用：在启动时只读核对永久普通表、UTF8、精确C身份、字段和目标非延迟主键。
// 参数说明：
// - ctx：原启动预算。
// - conn：固定来源的当前事务连接，不在检查期间切换池。
// 返回：必需表合同满足时nil；缺失、RLS、临时/非持久表、列或主键偏差拒绝，不执行DDL或数据探测写。
func validatePostgreSQLSchema(ctx context.Context, conn natx.DBTX) error {
	var encoding string
	if err := conn.QueryRowContext(ctx, "SHOW server_encoding").Scan(&encoding); err != nil {
		return err
	}
	if encoding != "UTF8" {
		return ErrPostgreSQLSchema
	}
	var kind, persistence string
	var rowSecurity, forced bool
	if err := conn.QueryRowContext(ctx, `SELECT c.relkind,c.relpersistence,c.relrowsecurity,c.relforcerowsecurity FROM pg_catalog.pg_class c
 JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relname='idempotency_record_v2'`).Scan(&kind, &persistence, &rowSecurity, &forced); err != nil {
		return err
	}
	if kind != "r" || persistence != "p" || rowSecurity || forced {
		return ErrPostgreSQLSchema
	}
	var inherited bool
	if err := conn.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits
 WHERE inhparent='public.idempotency_record_v2'::regclass OR inhrelid='public.idempotency_record_v2'::regclass)`).Scan(&inherited); err != nil {
		return err
	}
	// 继承表的主键不覆盖整个继承集合，不能据此把首次INSERT当成全命名空间唯一资格。
	if inherited {
		return ErrPostgreSQLSchema
	}
	rows, err := conn.QueryContext(ctx, `SELECT a.attname,a.atttypid::BIGINT,a.attnotnull,COALESCE(c.collname,''),COALESCE(n.nspname,'')
 FROM pg_catalog.pg_attribute a LEFT JOIN pg_catalog.pg_collation c ON c.oid=a.attcollation
 LEFT JOIN pg_catalog.pg_namespace n ON n.oid=c.collnamespace
 WHERE a.attrelid='public.idempotency_record_v2'::regclass AND a.attnum>0 AND NOT a.attisdropped`)
	if err != nil {
		return err
	}
	type column struct {
		oid       int64
		required  bool
		collation string
		namespace string
	}
	columns := make(map[string]column)
	for rows.Next() {
		var name string
		var value column
		if err := rows.Scan(&name, &value.oid, &value.required, &value.collation, &value.namespace); err != nil {
			return rowsFailure(rows, err)
		}
		columns[name] = value
		if len(columns) > 14 {
			return rowsFailure(rows, ErrPostgreSQLSchema)
		}
	}
	if err := rowsFailure(rows, rows.Err()); err != nil {
		return err
	}
	if len(columns) != 14 {
		return ErrPostgreSQLSchema
	}
	for _, spec := range []struct {
		name     string
		oid      int64
		required bool
	}{
		{
			name:     "tenant",
			oid:      25,
			required: true,
		},
		{
			name:     "subject",
			oid:      25,
			required: true,
		},
		{
			name:     "route_id",
			oid:      25,
			required: true,
		},
		{
			name:     "client_key",
			oid:      25,
			required: true,
		},
		{
			name:     "fingerprint",
			oid:      17,
			required: true,
		},
		{
			name:     "lease",
			oid:      17,
			required: true,
		},
		{
			name:     "generation",
			oid:      20,
			required: true,
		},
		{
			name:     "state",
			oid:      21,
			required: true,
		},
		{
			name: "status",
			oid:  23,
		},
		{
			name: "body",
			oid:  17,
		},
		{
			name: "headers",
			oid:  17,
		},
		{
			name:     "lease_expires_at_ms",
			oid:      20,
			required: true,
		},
		{
			name:     "created_at_ms",
			oid:      20,
			required: true,
		},
		{
			name:     "updated_at_ms",
			oid:      20,
			required: true,
		},
	} {
		actual, ok := columns[spec.name]
		if !ok || actual.oid != spec.oid || actual.required != spec.required {
			return ErrPostgreSQLSchema
		}
		if spec.oid == 25 && (actual.collation != "C" || actual.namespace != "pg_catalog") {
			return ErrPostgreSQLSchema
		}
	}
	keys, err := conn.QueryContext(ctx, `SELECT c.conname,c.condeferrable,c.convalidated,a.attname,k.ordinality,i.indisvalid,i.indisunique
 FROM pg_catalog.pg_constraint c CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY AS k(attnum,ordinality)
 JOIN pg_catalog.pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=k.attnum
 JOIN pg_catalog.pg_index i ON i.indexrelid=c.conindid
 WHERE c.conrelid='public.idempotency_record_v2'::regclass AND c.contype='p' ORDER BY k.ordinality`)
	if err != nil {
		return err
	}
	wanted := []string{
		"tenant",
		"subject",
		"route_id",
		"client_key",
	}
	count := 0
	for keys.Next() {
		var name, field string
		var deferrable, validated, valid, unique bool
		var position int
		if err := keys.Scan(&name, &deferrable, &validated, &field, &position, &valid, &unique); err != nil {
			return rowsFailure(keys, err)
		}
		if count >= len(wanted) || name != "idempotency_record_v2_pkey" || deferrable || !validated || !valid || !unique || field != wanted[count] || position != count+1 {
			return rowsFailure(keys, ErrPostgreSQLSchema)
		}
		count++
	}
	if err := rowsFailure(keys, keys.Err()); err != nil {
		return err
	}
	if count != 4 {
		return ErrPostgreSQLSchema
	}
	return nil
}
