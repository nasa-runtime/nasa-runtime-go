package naoutbox_pgsql

import (
	"context"
	"errors"

	"nasa/natx"
)

var ErrQuotaUnavailable = errors.New("naoutbox-pgsql: quota ledger operation unconfirmed")

type quotaFailure struct {
	cause error
}

const reserveTenantQuota = `UPDATE public.outbox_tenant_quota SET in_flight=in_flight+1,updated_at_ms=FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT
 WHERE tenant_id=$1 AND initialized AND in_flight>=0 AND in_flight<$2`
const readTenantQuota = `SELECT in_flight,initialized FROM public.outbox_tenant_quota WHERE tenant_id=$1`
const readTenantQuotaCurrent = readTenantQuota + ` FOR UPDATE`
const lockTenantQuota = `SELECT in_flight FROM public.outbox_tenant_quota WHERE tenant_id=$1 FOR UPDATE`
const countTenantQuota = `SELECT COUNT(*) FROM public.outbox_event WHERE tenant=$1 AND NOT dispatched AND NOT dead`
const initializeTenantQuota = `UPDATE public.outbox_tenant_quota SET in_flight=$1,initialized=TRUE,updated_at_ms=FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT WHERE tenant_id=$2`
const releaseTenantQuota = `UPDATE public.outbox_tenant_quota SET in_flight=in_flight-1,updated_at_ms=FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT WHERE tenant_id=$1 AND initialized AND in_flight>0`
const createTenantQuota = `INSERT INTO public.outbox_tenant_quota(tenant_id,in_flight) VALUES($1,0) ON CONFLICT(tenant_id) DO NOTHING`

// PostgreSQLQuotaLedger仅借用原事务来源，允许在写侧Ready前显式初始化已声明租户。
type PostgreSQLQuotaLedger struct {
	state *appendState
}

type QuotaLedgerConfig struct {
	Source        TransactionSource
	MaxOperations int
}

// NewPostgreSQLQuotaLedger 业务作用：准备无后台任务的账本管理入口，允许未初始化租户但拒绝结构或声明冲突。
// 参数说明：
// - ctx：独立准备的原预算。
// - config：固定原生PostgreSQL来源及1至1024的真实并行操作上限。
// 返回：完成只读检查的管理句柄；未启用配额、非法来源或结构不符拒绝，不执行迁移或自动初始化。
func NewPostgreSQLQuotaLedger(ctx context.Context, config QuotaLedgerConfig) (*PostgreSQLQuotaLedger, error) {
	if ctx == nil || nilSource(config.Source) || config.MaxOperations < 1 || config.MaxOperations > 1024 {
		observeConfiguration(false)
		return nil, ErrInvalid
	}
	identity := config.Source.Identity()
	if identity.Generation == 0 || identity.Driver != "github.com/lib/pq.Driver" && identity.Driver != "github.com/jackc/pgx/v5/stdlib.Driver" {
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
	ledger := &PostgreSQLQuotaLedger{state: &appendState{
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
	outboxLogger.Info("PostgreSQL outbox quota ledger prepared", "operation", "quota_ledger_prepared", "max_operations", config.MaxOperations, "tenants", len(quotas.keys))
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return ledger, nil
}

// Usage 业务作用：读取受限租户的精确账本值，供鉴权管理面使用而不是按租户扩张指标标签。
// 参数说明：
// - ctx：原读取预算或同源事务context。
// - tenant：必须存在于冻结声明的精确租户。
// 返回：当前事务可见的uint64值；缺行、未初始化、来源或提交失败返回0和错误，0不代表成功。
func (l *PostgreSQLQuotaLedger) Usage(ctx context.Context, tenant string) (uint64, error) {
	return l.operate(ctx, tenant, false)
}

// ReconcileTransactional 业务作用：在原业务事务中先锁账本再按当前持久待投事实初始化或重建额度。
// 参数说明：
// - ctx：必须携带READ COMMITTED的活跃同源事务；部署方应先统一全部写者及消费者的记账策略。
// - tenant：冻结声明中的精确租户。
// 返回：本事务内计数与初始化完成时交付数量，外层仍须提交；失败撤销原提交资格，不自动重试。
func (l *PostgreSQLQuotaLedger) ReconcileTransactional(ctx context.Context, tenant string) (uint64, error) {
	return l.operate(ctx, tenant, true)
}

// operate 业务作用：让单租户管理动作共用原来源、真实额度和安全诊断，不提供任意SQL入口。
// 参数说明：
// - ctx：原管理预算或同源事务context。
// - tenant：精确受限租户。
// - reconcile：是否执行必须位于原事务中的显式初始化。
// 返回：所需事务裁决成功才交付数值；事务内成功仍取决于外层提交，未知结果不造成功值。
func (l *PostgreSQLQuotaLedger) operate(ctx context.Context, tenant string, reconcile bool) (uint64, error) {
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
			var initialized bool
			if err := conn.QueryRowContext(txCtx, readTenantQuota, tenant).Scan(&usage, &initialized); err != nil {
				return errors.Join(ErrQuotaLedger, err)
			}
			if !initialized {
				return ErrQuotaLedger
			}
			return nil
		}
		if err := requireQuotaReconcileIsolation(txCtx, conn); err != nil {
			return err
		}
		if _, err := conn.ExecContext(txCtx, createTenantQuota, tenant); err != nil {
			return err
		}
		// 先取得所有记账参与者共享的账本行锁，再读取当前事实，防止在线增减被旧计数覆盖。
		if err := conn.QueryRowContext(txCtx, lockTenantQuota, tenant).Scan(&usage); err != nil {
			return err
		}
		// 账本行锁阻挡所有记账参与者，READ COMMITTED为计数语句建立当前快照，不能使用旧事务快照覆盖额度。
		if err := conn.QueryRowContext(txCtx, countTenantQuota, tenant).Scan(&usage); err != nil {
			return err
		}
		if _, err := conn.ExecContext(txCtx, initializeTenantQuota, int64(usage), tenant); err != nil {
			return err
		}
		var confirmed uint64
		var initialized bool
		// 在原账本行锁下复验数量与初始化，异常回执不能交付为有效账本。
		if err := conn.QueryRowContext(txCtx, readTenantQuotaCurrent, tenant).Scan(&confirmed, &initialized); err != nil {
			return err
		}
		if !initialized || confirmed != usage {
			return ErrQuotaLedger
		}
		return nil
	}, func(cause error) {
		s.observeQuota(cause)
		if cause == nil && reconcile {
			outboxLogger.Info("PostgreSQL tenant quota reconciliation staged", "operation", "quota_reconcile_staged")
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
func (l *PostgreSQLQuotaLedger) InFlight() int {
	if l == nil || l.state == nil {
		return 0
	}
	return int(l.state.active.Load())
}

// String 业务作用：默认格式化不展开租户策略和借用来源。
// 参数说明: 无。
// 返回：固定类型摘要。
func (l PostgreSQLQuotaLedger) String() string {
	return "naoutbox_pgsql.PostgreSQLQuotaLedger"
}

// GoString 业务作用：详细格式化同样保持配置和来源私有。
// 参数说明: 无。
// 返回：固定安全摘要。
func (l PostgreSQLQuotaLedger) GoString() string {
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
				outboxLogger.Info("PostgreSQL quota ledger operation recovered", "operation", "quota_ledger_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		outboxLogger.Debug("PostgreSQL quota ledger operation completed", "operation", "quota_ledger")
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
			outboxLogger.Error("PostgreSQL quota ledger operation unconfirmed", "operation", "quota_ledger_reject", "category", category, "suppressed", event.Suppressed)
		} else {
			outboxLogger.Warn("PostgreSQL quota ledger operation declined", "operation", "quota_ledger_reject", "category", category, "suppressed", event.Suppressed)
		}
	}
}
