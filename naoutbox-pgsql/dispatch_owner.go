package naoutbox_pgsql

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"

	"nasa/natx"
)

// DispatchOwnerSchema由宿主迁移创建共享租约权威，token只递增，构造器不隐式执行DDL。
const DispatchOwnerSchema = `CREATE TABLE public.outbox_dispatch_owner (
 owner_role TEXT COLLATE "C" NOT NULL CHECK(octet_length(owner_role) BETWEEN 1 AND 32),
 lane TEXT COLLATE "C" NOT NULL CHECK(octet_length(lane) BETWEEN 1 AND 64),
 owner_id TEXT COLLATE "C" NOT NULL CHECK(octet_length(owner_id) BETWEEN 1 AND 64),
 fencing_token BIGINT NOT NULL CHECK(fencing_token>0),
 lease_until_ms BIGINT NOT NULL CHECK(lease_until_ms>=0),
 CONSTRAINT outbox_dispatch_owner_pkey PRIMARY KEY(owner_role,lane)
);
CREATE INDEX outbox_dispatch_owner_lease_idx ON public.outbox_dispatch_owner(lease_until_ms,owner_role,lane);`

const claimDispatchOwner = `INSERT INTO public.outbox_dispatch_owner(owner_role,lane,owner_id,fencing_token,lease_until_ms)
 VALUES($2,$3,$1,1,FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT+30000)
 ON CONFLICT ON CONSTRAINT outbox_dispatch_owner_pkey DO UPDATE SET owner_id=EXCLUDED.owner_id,
 fencing_token=outbox_dispatch_owner.fencing_token+1,
 lease_until_ms=FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT+30000
 WHERE outbox_dispatch_owner.lease_until_ms<FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT
 AND outbox_dispatch_owner.lease_until_ms>=0 AND outbox_dispatch_owner.fencing_token BETWEEN 1 AND 9223372036854775806
 RETURNING fencing_token`

const ensureDispatchOwner = `SELECT fencing_token FROM public.outbox_dispatch_owner
 WHERE owner_role=$3 AND lane=$4 AND owner_id=$1 AND fencing_token=$2
 AND lease_until_ms>=FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT FOR UPDATE`

type dispatchClaim struct {
	id      string
	token   int64
	channel string
}

// validateOwnerSchema 业务作用：只读核对持久权威的永久表、字节精确字段与复合主键，拒绝被隐藏或分裂的租约。
// 参数说明：
// - ctx：原准备预算。
// - conn：固定来源的当前事务连接。
// 返回：五列和有效非延迟主键符合时nil，不审计完整CHECK、触发器或权限，也不更改表。
func validateOwnerSchema(ctx context.Context, conn natx.DBTX) error {
	var compatible bool
	err := conn.QueryRowContext(ctx, `SELECT c.relkind='r' AND c.relpersistence='p' AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity
 AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhparent=c.oid OR i.inhrelid=c.oid)
 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
 WHERE n.nspname='public' AND c.relname='outbox_dispatch_owner'`).Scan(&compatible)
	if err != nil {
		return err
	}
	if !compatible {
		return ErrSchema
	}
	var count, matching int
	err = conn.QueryRowContext(ctx, `SELECT COUNT(*),COUNT(*) FILTER(WHERE a.attnotnull AND a.attidentity='' AND a.attgenerated=''
 AND a.atttypid=expected.oid AND (expected.oid<>25 OR (col.collname='C' AND ns.nspname='pg_catalog')))
 FROM pg_catalog.pg_attribute a
 LEFT JOIN (VALUES('owner_role',25::OID),('lane',25::OID),('owner_id',25::OID),('fencing_token',20::OID),('lease_until_ms',20::OID)) expected(name,oid) ON expected.name=a.attname
 LEFT JOIN pg_catalog.pg_collation col ON col.oid=a.attcollation LEFT JOIN pg_catalog.pg_namespace ns ON ns.oid=col.collnamespace
 WHERE a.attrelid='public.outbox_dispatch_owner'::regclass AND a.attnum>0 AND NOT a.attisdropped`).Scan(&count, &matching)
	if err != nil {
		return err
	}
	if count != 5 || matching != 5 {
		return ErrSchema
	}
	err = conn.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_constraint c JOIN pg_catalog.pg_index i ON i.indexrelid=c.conindid
 WHERE c.conrelid='public.outbox_dispatch_owner'::regclass AND c.conname='outbox_dispatch_owner_pkey' AND c.contype='p'
 AND NOT c.condeferrable AND c.convalidated AND i.indisvalid AND i.indisunique
 AND c.conkey=ARRAY[(SELECT attnum FROM pg_catalog.pg_attribute WHERE attrelid=c.conrelid AND attname='owner_role'),
 (SELECT attnum FROM pg_catalog.pg_attribute WHERE attrelid=c.conrelid AND attname='lane')]::SMALLINT[])`).Scan(&compatible)
	if err != nil {
		return err
	}
	if !compatible {
		return ErrSchema
	}
	return nil
}

// claim 业务作用：以数据库时钟原子创建或接管原协议的固定lane权威，提交确认前不向外发布claim。
// 参数说明：
// - ctx：原轮次预算。
// 返回：成功提交后交付随机owner与正token；其它owner未到期返回空claim，损坏或代际耗尽拒绝。
func (s *dispatchState) claim(ctx context.Context) (dispatchClaim, error) {
	var entropy [16]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return dispatchClaim{}, ErrDispatchEntropy
	}
	claim := dispatchClaim{
		id:      hex.EncodeToString(entropy[:]),
		channel: s.channel,
	}
	role, lane := dispatchAuthority(s.channel)
	err := s.run(ctx, func(txCtx context.Context, conn natx.DBTX) error {
		if err := validateDispatchMode(txCtx, conn, s.channel != "", s.quotas); err != nil {
			return err
		}
		err := conn.QueryRowContext(txCtx, claimDispatchOwner, claim.id, role, lane).Scan(&claim.token)
		if err == nil {
			if claim.token <= 0 {
				return ErrDispatchCorrupt
			}
			return nil
		}
		if err != sql.ErrNoRows {
			return err
		}
		var token, lease, ownerBytes int64
		var expired bool
		if err := conn.QueryRowContext(txCtx, `SELECT fencing_token,lease_until_ms,octet_length(owner_id),
 lease_until_ms<FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT FROM public.outbox_dispatch_owner
 WHERE owner_role=$1 AND lane=$2 FOR UPDATE`, role, lane).Scan(&token, &lease, &ownerBytes, &expired); err != nil {
			return err
		}
		if token <= 0 || lease < 0 || ownerBytes < 1 || ownerBytes > 64 {
			return ErrDispatchCorrupt
		}
		if expired && token == 9223372036854775807 {
			// token耗尽不能回绕，否则旧实例可能再次获得相同数字的写入权威。
			return ErrDispatchExhausted
		}
		claim.token = 0
		return nil
	})
	if err != nil {
		// COMMIT未知时租约可能已经落库，不能交付一个尚未确认授予的权威继续发布。
		return dispatchClaim{}, err
	}
	return claim, nil
}

// ensureOwner 业务作用：在后续候选读取或结果写的同一事务锁定原owner行，阻止复验后被接管。
// 参数说明：
// - ctx：当前原预算事务context。
// - conn：即将读取或确认事件的同一事务连接。
// - claim：原轮次已确认提交的owner与token。
// 返回：原权威尚未过期为nil；失权或证据不足时在任何后续动作前拒绝。
func ensureOwner(ctx context.Context, conn natx.DBTX, claim dispatchClaim) error {
	var token int64
	role, lane := dispatchAuthority(claim.channel)
	if err := conn.QueryRowContext(ctx, ensureDispatchOwner, claim.id, claim.token, role, lane).Scan(&token); err != nil {
		if err == sql.ErrNoRows {
			return ErrDispatchAuthority
		}
		return err
	}
	if token != claim.token || token <= 0 {
		return ErrDispatchAuthority
	}
	return nil
}

// renew 业务作用：每次外部发布前续租原未过期权威，失效租约不能被原实例重新激活。
// 参数说明：
// - ctx：原轮次预算。
// - claim：原已提交的owner与token。
// 返回：续租事务明确提交时nil；过期、被接管、SQL或COMMIT未知都拒绝本次发布。
func (s *dispatchState) renew(ctx context.Context, claim dispatchClaim) error {
	if claim.channel != s.channel {
		// 不能借其它协议或lane的已提交token为当前执行器续租。
		return ErrDispatchAuthority
	}
	role, lane := dispatchAuthority(claim.channel)
	return s.run(ctx, func(txCtx context.Context, conn natx.DBTX) error {
		result, err := conn.ExecContext(txCtx, `UPDATE public.outbox_dispatch_owner SET lease_until_ms=FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT+30000
 WHERE owner_role=$3 AND lane=$4 AND owner_id=$1 AND fencing_token=$2
 AND lease_until_ms>=FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT`, claim.id, claim.token, role, lane)
		return exactOwnerWrite(result, err)
	})
}

// release 业务作用：全部本地结果确认后按原token提前释放，旧实例不能缩短新owner的租约。
// 参数说明：
// - ctx：原轮次剩余预算。
// - claim：原owner与token，不按名称重新获取。
// 返回：原释放事务明确提交时nil，失权或失败保留证据；异常轮次不调用此入口。
func (s *dispatchState) release(ctx context.Context, claim dispatchClaim) error {
	if claim.channel != s.channel {
		// 旧轮次只能释放自身原权威，跨lane token不能缩短另一租约。
		return ErrDispatchAuthority
	}
	role, lane := dispatchAuthority(claim.channel)
	return s.run(ctx, func(txCtx context.Context, conn natx.DBTX) error {
		result, err := conn.ExecContext(txCtx, `UPDATE public.outbox_dispatch_owner SET lease_until_ms=0
 WHERE owner_role=$3 AND lane=$4 AND owner_id=$1 AND fencing_token=$2`, claim.id, claim.token, role, lane)
		return exactOwnerWrite(result, err)
	})
}

// exactOwnerWrite 业务作用：要求续租或释放恰好作用于原权威，不能把零更新当作正常成功。
// 参数说明：
// - result：数据库更新回执。
// - cause：原语句结果。
// 返回：恰好一行确认时nil，其它回执或驱动失败拒绝。
func exactOwnerWrite(result sql.Result, cause error) error {
	if cause != nil {
		return cause
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return ErrDispatchAuthority
	}
	return nil
}
