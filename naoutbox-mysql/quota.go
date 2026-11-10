package naoutbox_mysql

import (
	"context"
	"errors"

	"nasa/natx"
)

var ErrQuotaUnavailable = errors.New("naoutbox-mysql: quota ledger operation unconfirmed")

type quotaFailure struct {
	cause error
}

const reserveTenantQuota = `UPDATE outbox_tenant_quota SET in_flight=in_flight+1
 WHERE tenant_id=? AND initialized=1 AND in_flight<?`
const readTenantQuota = `SELECT in_flight,initialized FROM outbox_tenant_quota WHERE tenant_id=?`
const readTenantQuotaCurrent = readTenantQuota + ` FOR UPDATE`
const lockTenantQuota = `SELECT in_flight FROM outbox_tenant_quota WHERE tenant_id=? FOR UPDATE`
const countTenantQuota = `SELECT COUNT(*) FROM outbox_event WHERE tenant=? AND dispatched=0 AND dead=0 FOR UPDATE`
const initializeTenantQuota = `UPDATE outbox_tenant_quota SET in_flight=?,initialized=1 WHERE tenant_id=?`

// MySQLQuotaLedger仅借用原事务来源，允许在写侧Ready前显式初始化已声明租户。
type MySQLQuotaLedger struct {
	state *appendState
}

type QuotaLedgerConfig struct {
	Source        TransactionSource
	MaxOperations int
}

// NewMySQLQuotaLedger 业务作用：准备无后台任务的账本管理入口，允许未初始化租户但拒绝结构或声明冲突。
// 参数说明：
// - ctx：独立准备的原预算。
// - config：固定原生MySQL来源及1至1024的真实并行操作上限。
// 返回：完成只读检查的管理句柄；未启用配额、非法来源或结构不符拒绝，不执行迁移或自动初始化。
func NewMySQLQuotaLedger(ctx context.Context, config QuotaLedgerConfig) (*MySQLQuotaLedger, error) {
	if ctx == nil || nilSource(config.Source) || config.MaxOperations < 1 || config.MaxOperations > 1024 {
		observeConfiguration(false)
		return nil, ErrInvalid
	}
	identity := config.Source.Identity()
	if identity.Generation == 0 || identity.Driver != "github.com/go-sql-driver/mysql.MySQLDriver" {
		observeConfiguration(false)
		return nil, ErrInvalid
	}
	routing, err := frozenChannelRoutes(ctx)
	if err != nil {
		return nil, err
	}
	quotas, err := frozenTenantQuotas(ctx)
	if err != nil {
		return nil, err
	}
	if len(quotas.keys) == 0 {
		observeConfiguration(false)
		return nil, ErrMode
	}
	ledger := &MySQLQuotaLedger{state: &appendState{
		source:   config.Source,
		identity: identity,
		limit:    config.MaxOperations,
		routing:  routing,
		quotas:   quotas,
	}}
	if err := ledger.state.runObserved(ctx, false, func(txCtx context.Context, conn natx.DBTX) error {
		return validateSchemaWithPolicies(txCtx, conn, routing, quotas, false)
	}, ledger.state.observeQuota); err != nil {
		return nil, &quotaFailure{cause: err}
	}
	observeConfiguration(true)
	outboxLogger.Info("MySQL outbox quota ledger prepared", "operation", "quota_ledger_prepared", "max_operations", config.MaxOperations, "tenants", len(quotas.keys))
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return ledger, nil
}

// reserveQuota 业务作用：在事件INSERT之前按原受信租户预留一个在飞名额，零上限同样执行禁止新增裁决。
// 参数说明：
// - ctx：原业务事务预算。
// - conn：本次追加的同源事务连接。
// - tenant：入口确定的精确归因，兼容入口的system同样不能绕过配额。
// 返回：未配置或预留确认成功时nil；未初始化、上限不足及未知回执拒绝并由原事务回滚。
func (s *appendState) reserveQuota(ctx context.Context, conn natx.DBTX, tenant string) error {
	if s.quotas == nil || len(s.quotas.keys) == 0 {
		return nil
	}
	limit, configured, err := s.quotas.quotas.LimitOf(tenant)
	if err != nil {
		return ErrInvalid
	}
	if !configured {
		return nil
	}
	// 原生MySQL驱动以无符号整数协议绑定完整uint64，不能经有符号值、浮点或文本推断缩窄上限。
	update, err := conn.ExecContext(ctx, reserveTenantQuota, tenant, limit)
	if err != nil {
		return err
	}
	count, err := update.RowsAffected()
	if err != nil {
		return err
	}
	if count == 1 {
		if event := s.quotaRejectGate.Recovery(); event.Emit {
			outboxLogger.Info("MySQL tenant quota reservation recovered", "operation", "quota_reservation_recovered", "suppressed", event.Suppressed)
		}
		return nil
	}
	if count != 0 {
		return ErrQuotaLedger
	}
	var usage uint64
	var initialized int
	if err := conn.QueryRowContext(ctx, readTenantQuotaCurrent, tenant).Scan(&usage, &initialized); err != nil {
		return errors.Join(ErrQuotaLedger, err)
	}
	// 初始化证据缺失与额度不足语义不同，不能把部署拒绝伪装为正常容量耗尽。
	if initialized != 1 || usage < limit {
		return ErrQuotaLedger
	}
	for {
		previous := quotaRejections.Load()
		if previous == ^uint64(0) || quotaRejections.CompareAndSwap(previous, previous+1) {
			break
		}
	}
	return ErrQuotaExceeded
}

// Usage 业务作用：读取受限租户的精确账本值，供鉴权管理面使用而不是按租户扩张指标标签。
// 参数说明：
// - ctx：原读取预算或同源事务context。
// - tenant：必须存在于冻结声明的精确租户。
// 返回：当前事务可见的uint64值；缺行、未初始化、来源或提交失败返回0和错误，0不代表成功。
func (l *MySQLQuotaLedger) Usage(ctx context.Context, tenant string) (uint64, error) {
	return l.operate(ctx, tenant, false)
}

// ReconcileTransactional 业务作用：在原业务事务中先锁账本再按当前持久待投事实初始化或重建额度。
// 参数说明：
// - ctx：必须携带活跃同源事务；部署方应先统一全部写者及消费者的记账策略。
// - tenant：冻结声明中的精确租户。
// 返回：本事务内计数与初始化完成时交付数量，外层仍须提交；失败撤销原提交资格，不自动重试。
func (l *MySQLQuotaLedger) ReconcileTransactional(ctx context.Context, tenant string) (uint64, error) {
	return l.operate(ctx, tenant, true)
}

// operate 业务作用：让单租户管理动作共用原来源、真实额度和安全诊断，不提供任意SQL入口。
// 参数说明：
// - ctx：原管理预算或同源事务context。
// - tenant：精确受限租户。
// - reconcile：是否执行必须位于原事务中的显式初始化。
// 返回：所需事务裁决成功才交付数值；事务内成功仍取决于外层提交，未知结果不造成功值。
func (l *MySQLQuotaLedger) operate(ctx context.Context, tenant string, reconcile bool) (uint64, error) {
	if l == nil || l.state == nil {
		return 0, reject(ctx, ErrInvalid)
	}
	s := l.state
	var usage uint64
	err := s.runObserved(ctx, reconcile, func(txCtx context.Context, conn natx.DBTX) error {
		_, configured, err := s.quotas.quotas.LimitOf(tenant)
		if err != nil || !configured {
			return ErrInvalid
		}
		if !reconcile {
			var initialized int
			if err := conn.QueryRowContext(txCtx, readTenantQuota, tenant).Scan(&usage, &initialized); err != nil {
				return errors.Join(ErrQuotaLedger, err)
			}
			if initialized != 1 {
				return ErrQuotaLedger
			}
			return nil
		}
		if _, err := conn.ExecContext(txCtx, `INSERT IGNORE INTO outbox_tenant_quota(tenant_id,in_flight) VALUES(?,0)`, tenant); err != nil {
			return err
		}
		// 先取得所有记账参与者共享的账本行锁，再读取当前事实，防止在线增减被旧计数覆盖。
		if err := conn.QueryRowContext(txCtx, lockTenantQuota, tenant).Scan(&usage); err != nil {
			return err
		}
		// 使用锁定读而非REPEATABLE READ旧快照，外层事务此前做过读取也不能覆盖较新的已提交事实。
		if err := conn.QueryRowContext(txCtx, countTenantQuota, tenant).Scan(&usage); err != nil {
			return err
		}
		if _, err := conn.ExecContext(txCtx, initializeTenantQuota, usage, tenant); err != nil {
			return err
		}
		var confirmed uint64
		var initialized int
		// UPDATE可能没有改变值，普通快照读仍可能看到外层旧账本；最终证据也必须来自当前锁定读。
		if err := conn.QueryRowContext(txCtx, readTenantQuotaCurrent, tenant).Scan(&confirmed, &initialized); err != nil {
			return err
		}
		if initialized != 1 || confirmed != usage {
			return ErrQuotaLedger
		}
		return nil
	}, func(cause error) {
		s.observeQuota(cause)
		if cause == nil && reconcile {
			outboxLogger.Info("MySQL tenant quota reconciliation staged", "operation", "quota_reconcile_staged")
		}
	})
	if err != nil {
		return 0, &quotaFailure{cause: err}
	}
	return usage, nil
}

// Error 业务作用：管理动作默认诊断不展开原驱动、事务或租户材料。
// 参数说明: 无。
// 返回：固定账本操作未确认摘要。
func (e *quotaFailure) Error() string {
	return ErrQuotaUnavailable.Error()
}

// Unwrap 业务作用：保留授权调用方显式检查的原事务与SQL证据。
// 参数说明: 无。
// 返回：原原因，空错误为nil。
func (e *quotaFailure) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// Is 业务作用：允许调用方识别管理动作不可用分类，不解析默认摘要。
// 参数说明：
// - target：待比较的错误分类。
// 返回：ErrQuotaUnavailable为true，其它原因沿原错误链匹配。
func (e *quotaFailure) Is(target error) bool {
	return target == ErrQuotaUnavailable
}

// GoString 业务作用：详细格式化同样不展开底层连接与业务材料。
// 参数说明: 无。
// 返回：固定安全摘要。
func (e quotaFailure) GoString() string {
	return ErrQuotaUnavailable.Error()
}

// InFlight 业务作用：观察管理句柄及其值副本尚未结束的真实SQL和诊断责任。
// 参数说明: 无。
// 返回：当前实际操作数，零值为0；不授予后续操作资格。
func (l *MySQLQuotaLedger) InFlight() int {
	if l == nil || l.state == nil {
		return 0
	}
	return int(l.state.active.Load())
}

// String 业务作用：默认格式化不展开租户策略和借用来源。
// 参数说明: 无。
// 返回：固定类型摘要。
func (l MySQLQuotaLedger) String() string {
	return "naoutbox_mysql.MySQLQuotaLedger"
}

// GoString 业务作用：详细格式化同样保持配置和来源私有。
// 参数说明: 无。
// 返回：固定安全摘要。
func (l MySQLQuotaLedger) GoString() string {
	return l.String()
}

// observeQuota 业务作用：用固定三类门禁观察真实管理结果，不按租户保留状态或打印原错误。
// 参数说明：
// - cause：原操作结果。
// 返回：执行失败ERROR，容量/取消WARN，恢复INFO；日志结束前由调用方保留操作额度。
func (s *appendState) observeQuota(cause error) {
	if cause == nil {
		for i := range s.quotaFaults {
			if event := s.quotaFaults[i].Recovery(); event.Emit {
				outboxLogger.Info("MySQL quota ledger operation recovered", "operation", "quota_ledger_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		outboxLogger.Debug("MySQL quota ledger operation completed", "operation", "quota_ledger")
		return
	}
	category := 0
	if errors.Is(cause, ErrCapacity) || errors.Is(cause, natx.ErrCapacity) || errors.Is(cause, natx.ErrSourceClosed) {
		category = 1
	} else if errors.Is(cause, context.Canceled) || errors.Is(cause, context.DeadlineExceeded) {
		category = 2
	}
	if event := s.quotaFaults[category].Failure(); event.Emit {
		if category == 0 {
			outboxLogger.Error("MySQL quota ledger operation unconfirmed", "operation", "quota_ledger_reject", "category", category, "suppressed", event.Suppressed)
		} else {
			outboxLogger.Warn("MySQL quota ledger operation declined", "operation", "quota_ledger_reject", "category", category, "suppressed", event.Suppressed)
		}
	}
}
