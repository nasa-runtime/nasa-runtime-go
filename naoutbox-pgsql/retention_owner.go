package naoutbox_pgsql

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"

	"nasa/natx"
)

const claimRetentionOwner = `INSERT INTO public.outbox_dispatch_owner(owner_role,lane,owner_id,fencing_token,lease_until_ms)
 VALUES('retention','global',$1,1,FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT+$2)
 ON CONFLICT ON CONSTRAINT outbox_dispatch_owner_pkey DO UPDATE SET owner_id=EXCLUDED.owner_id,
 fencing_token=outbox_dispatch_owner.fencing_token+1,
 lease_until_ms=FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT+$2
 WHERE outbox_dispatch_owner.lease_until_ms<FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT
 AND outbox_dispatch_owner.lease_until_ms>=0 AND outbox_dispatch_owner.fencing_token BETWEEN 1 AND 9223372036854775806
 RETURNING fencing_token`

type retentionClaim struct {
	id    string
	token int64
}

// claim 业务作用：只在独立retention/global主键取得数据库时钟租约，确认提交前不交付owner与token。
// 参数说明：
// - ctx：本轮原剩余预算。
// 返回：已确认随机owner及正token；有效竞争返回token0，损坏或token耗尽拒绝，不回绕或借用投递角色。
func (s *retentionState) claim(ctx context.Context) (retentionClaim, error) {
	var entropy [16]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return retentionClaim{}, ErrRetentionEntropy
	}
	claim := retentionClaim{id: hex.EncodeToString(entropy[:])}
	leaseMS := s.policy.Snapshot().RoundTimeBudgetMS + 60000
	err := s.run(ctx, func(txCtx context.Context, conn natx.DBTX) error {
		if err := validateDispatchMode(txCtx, conn, s.routing.laneMode, s.quotas); err != nil {
			return err
		}
		// 只在retention专用主键接管已到期权威，提交确认前token仅为私有候选，不能移交后续动作。
		err := conn.QueryRowContext(txCtx, claimRetentionOwner, claim.id, leaseMS).Scan(&claim.token)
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
		if err := conn.QueryRowContext(txCtx, `SELECT fencing_token,lease_until_ms,octet_length(owner_id),lease_until_ms<FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT
 FROM public.outbox_dispatch_owner WHERE owner_role='retention' AND lane='global' FOR UPDATE`).Scan(&token, &lease, &ownerBytes, &expired); err != nil {
			return err
		}
		// 损坏或不完整的持久权威不能伪装为正常竞争，否则后续实例会绕过共同的拒绝门禁。
		if token <= 0 || lease < 0 || ownerBytes < 1 || ownerBytes > 64 {
			return ErrDispatchCorrupt
		}
		if expired && token == 9223372036854775807 {
			// 数字不得回绕，否则旧执行者可能再次持有相同token并越过fencing。
			return ErrRetentionExhausted
		}
		// 活跃租约仍属于另一执行者，零token只表达让路，不授予读取、归档或删除权。
		claim.token = 0
		return nil
	})
	if err != nil {
		// 未确认claim提交可能已落库，不能持未经确认的权威继续归档或删除；租约自然到期保留门禁。
		return retentionClaim{}, err
	}
	return claim, nil
}

// ensureRetentionOwner 业务作用：在即将读取或删除的同一事务中锁定原retention权威，阻止接管穿过复验窗口。
// 参数说明：
// - ctx：当前原事务预算。
// - conn：执行后续动作的同一连接。
// - claim：本轮已经确认提交的owner及token。
// 返回：原身份、token及数据库时钟租约都有效时nil；证据不足或失权立即拒绝。
func ensureRetentionOwner(ctx context.Context, conn natx.DBTX, claim retentionClaim) error {
	var token int64
	// 同事务锁住原owner行并复验身份及期限；缺席或过期都必须在后续动作之前停止。
	if err := conn.QueryRowContext(ctx, ensureDispatchOwner, claim.id, claim.token, "retention", "global").Scan(&token); err != nil {
		if err == sql.ErrNoRows {
			return ErrRetentionAuthority
		}
		return err
	}
	if token <= 0 || token != claim.token {
		return ErrRetentionAuthority
	}
	return nil
}

// release 业务作用：只缩短本轮已确认token的租约，不删除权威行或影响已经接管的新owner。
// 参数说明：
// - ctx：原轮次剩余期限，不为释放创建新预算。
// - claim：原随机owner与递增token。
// 返回：原释放事务确认且恰好一行时nil；未知或失权保留错误，由数据库租约门禁收口。
func (s *retentionState) release(ctx context.Context, claim retentionClaim) error {
	return s.run(ctx, func(txCtx context.Context, conn natx.DBTX) error {
		// 必须同时匹配旧owner与token，失权执行者不能清除或缩短新owner的租约。
		result, err := conn.ExecContext(txCtx, `UPDATE public.outbox_dispatch_owner SET lease_until_ms=0 WHERE owner_role='retention' AND lane='global' AND owner_id=$1 AND fencing_token=$2`, claim.id, claim.token)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil {
			return err
		}
		// 零行不证明原权威已释放，须保留失权或不确定证据，而不能报告健康退出。
		if count != 1 {
			return ErrRetentionAuthority
		}
		return nil
	})
}
