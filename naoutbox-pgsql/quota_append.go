package naoutbox_pgsql

import (
	"context"
	"errors"

	"nasa/naoutbox-core"
	"nasa/natx"
)

const existingQuotaEvent = `SELECT EXISTS(SELECT 1 FROM public.outbox_event WHERE event_id=$1)`

// requireQuotaReconcileIsolation 业务作用：拒绝用固定旧事务快照重建在线账本，避免已提交的新事实被旧计数覆盖。
// 参数说明：
// - ctx：原管理事务预算。
// - conn：必须保持原事务的连接。
// 返回：READ COMMITTED时nil；其它隔离级别拒绝，不更改会话或创建替代事务。
func requireQuotaReconcileIsolation(ctx context.Context, conn natx.DBTX) error {
	var isolation string
	if err := conn.QueryRowContext(ctx, `SHOW transaction_isolation`).Scan(&isolation); err != nil {
		return err
	}
	if isolation != "read committed" {
		// PostgreSQL锁定读不能为REPEATABLE READ更换事务快照，必须在任何初始化副作用之前拒绝。
		return ErrMode
	}
	return nil
}

// quotaDuplicate 业务作用：在预留前或上限拒绝后重新核对重复身份，只有完整相同内容才能免占额度。
// 参数说明：
// - ctx：原业务事务预算。
// - conn：原同源事务连接。
// - event：已经确定受信归因的事件。
// - channel：原冻结路由。
// 返回：存在且完整核验成功时true,nil；缺失为false,nil，异内容或异常状态拒绝。
func (s *appendState) quotaDuplicate(ctx context.Context, conn natx.DBTX, event naoutbox_core.OutboxEvent, channel string) (bool, error) {
	var exists bool
	if err := conn.QueryRowContext(ctx, existingQuotaEvent, event.EventID).Scan(&exists); err != nil {
		return false, err
	}
	if !exists {
		return false, nil
	}
	return true, verifyDuplicate(ctx, conn, event, s.payloadLimit, channel)
}

// reserveQuota 业务作用：为真正新增的受限事件预留名额，完整重复在满额时仍可重放且不登记提示。
// 参数说明：
// - ctx：原业务事务预算。
// - conn：事件INSERT共用的原连接。
// - event：原稳定事件与受信租户归因。
// - channel：原冻结目标通道。
// 返回：预留成功交付true,false；已核验重复为false,true；未受限为false,false，拒绝由原事务回滚。
func (s *appendState) reserveQuota(ctx context.Context, conn natx.DBTX, event naoutbox_core.OutboxEvent, channel string) (bool, bool, error) {
	if s.quotas == nil || len(s.quotas.keys) == 0 {
		return false, false, nil
	}
	limit, capped, err := s.quotas.quotas.LimitOf(event.Tenant)
	if err != nil {
		return false, false, ErrInvalid
	}
	if !capped {
		return false, false, nil
	}
	if duplicate, err := s.quotaDuplicate(ctx, conn, event, channel); err != nil || duplicate {
		return false, duplicate, err
	}
	update, err := conn.ExecContext(ctx, reserveTenantQuota, event.Tenant, int64(limit))
	if err != nil {
		return false, false, err
	}
	count, err := update.RowsAffected()
	if err != nil {
		return false, false, err
	}
	if count == 1 {
		if event := s.quotaRejectGate.Recovery(); event.Emit {
			outboxLogger.Info("PostgreSQL tenant quota reservation recovered", "operation", "quota_reservation_recovered", "suppressed", event.Suppressed)
		}
		return true, false, nil
	}
	if count != 0 {
		return false, false, ErrQuotaLedger
	}
	// 等待账本锁期间可能已有同一身份提交；复验完整内容，不能把既有事实当作新的容量请求。
	if duplicate, err := s.quotaDuplicate(ctx, conn, event, channel); err != nil || duplicate {
		return false, duplicate, err
	}
	var usage uint64
	var initialized bool
	if err := conn.QueryRowContext(ctx, readTenantQuotaCurrent, event.Tenant).Scan(&usage, &initialized); err != nil {
		return false, false, errors.Join(ErrQuotaLedger, err)
	}
	if !initialized || usage < limit {
		return false, false, ErrQuotaLedger
	}
	for {
		previous := quotaRejections.Load()
		if previous == ^uint64(0) || quotaRejections.CompareAndSwap(previous, previous+1) {
			break
		}
	}
	return false, false, ErrQuotaExceeded
}

// releaseQuota 业务作用：在原事务内释放一个已预留名额，供离流确认及竞争重复补偿共同使用。
// 参数说明：
// - ctx：原业务或确认事务预算。
// - conn：持有事件变更及原记账责任的连接。
// - tenant：原事件的受信归因。
// - policy：原冻结配额声明，nil或空声明不参与记账。
// 返回：未配置或一个已初始化正余额精确减一时nil；欠账或异常回执拒绝并回滚原事务。
func releaseQuota(ctx context.Context, conn natx.DBTX, tenant string, policy *tenantQuotaPolicy) error {
	if policy == nil || len(policy.keys) == 0 {
		return nil
	}
	_, capped, err := policy.quotas.LimitOf(tenant)
	if err != nil {
		return ErrQuotaLedger
	}
	if !capped {
		return nil
	}
	result, err := conn.ExecContext(ctx, releaseTenantQuota, tenant)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return ErrQuotaLedger
	}
	return nil
}

// lockQuota 业务作用：在失败计数前取得受限租户账本锁，统一对账与离流动作的控制顺序。
// 参数说明：
// - ctx：原控制事务预算。
// - conn：保持原owner权威的同一事务连接。
// - tenant：本轮原持久事件归因。
// - policy：原冻结配额声明。
// 返回：未受限或有效账本锁已持有时nil，缺行、未初始化或负值拒绝，不替换账本。
func lockQuota(ctx context.Context, conn natx.DBTX, tenant string, policy *tenantQuotaPolicy) error {
	_, capped, err := policy.quotas.LimitOf(tenant)
	if err != nil {
		return ErrQuotaLedger
	}
	if !capped {
		return nil
	}
	var usage uint64
	var initialized bool
	if err := conn.QueryRowContext(ctx, readTenantQuotaCurrent, tenant).Scan(&usage, &initialized); err != nil {
		return errors.Join(ErrQuotaLedger, err)
	}
	if !initialized {
		return ErrQuotaLedger
	}
	return nil
}
