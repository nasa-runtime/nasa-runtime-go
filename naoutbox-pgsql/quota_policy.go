package naoutbox_pgsql

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync/atomic"

	"nasa/nalog"
	"nasa/naoutbox-core"
)

var (
	ErrQuotasFrozen   = errors.New("naoutbox-pgsql: tenant quotas already frozen")
	ErrQuotasBusy     = errors.New("naoutbox-pgsql: tenant quota preparation active")
	ErrQuotaExceeded  = errors.New(naoutbox_core.TenantQuotaExceededReason)
	ErrQuotaLedger    = errors.New("naoutbox-pgsql: tenant quota ledger unavailable or inconsistent")
	processQuotas     atomic.Pointer[tenantQuotaPolicy]
	quotasPreparing   atomic.Bool
	quotaPolicyFaults [4]nalog.EventGate
	quotaRejections   atomic.Uint64
)

type tenantQuotaPolicy struct {
	quotas naoutbox_core.TenantQuotas
	keys   []string
}

type TenantQuotaSnapshot struct {
	Installed bool
	Enabled   bool
	Tenants   int
	Preparing bool
}

// InstallTenantQuotas 业务作用：在任何PostgreSQL组件准备前冻结完整租户上限，防止运行期更换记账参与集合。
// 参数说明：
// - ctx：不含SQL作用域的原独立准备预算。
// - limits：最多1024个精确租户与正BIGINT上限，上限必须为1至9223372036854775807，未列出不限；调用结束前不得并发修改。
// 返回：首次发布或完整同值重放时nil；异值、繁忙或取消拒绝，不执行DDL或初始化账本。
func InstallTenantQuotas(ctx context.Context, limits map[string]uint64) error {
	_, err := prepareTenantQuotas(ctx, limits)
	return err
}

// TenantQuotaOf 业务作用：只读查询当前进程的精确租户上限，不取得额度或冻结默认策略。
// 参数说明：
// - tenant：已认证的原租户身份。
// 返回：命中时交付原上限与true，未安装或未配置为0,false，非法身份拒绝。
func TenantQuotaOf(tenant string) (uint64, bool, error) {
	if _, err := naoutbox_core.NewOutboxWriteContext(tenant); err != nil {
		return 0, false, ErrInvalid
	}
	if policy := processQuotas.Load(); policy != nil {
		return policy.quotas.LimitOf(tenant)
	}
	return 0, false, nil
}

// TenantQuotaState 业务作用：观察有界声明的冻结状态，不暴露租户与上限。
// 参数说明: 无。
// 返回：Installed仅指进程配置已发布，不能代替账本初始化与组件准备成功。
func TenantQuotaState() TenantQuotaSnapshot {
	snapshot := TenantQuotaSnapshot{Preparing: quotasPreparing.Load()}
	if policy := processQuotas.Load(); policy != nil {
		snapshot.Installed = true
		snapshot.Tenants = len(policy.keys)
		snapshot.Enabled = len(policy.keys) != 0
	}
	return snapshot
}

// QuotaRejectionsTotal 业务作用：提供进程内因上限不足拒绝追加的低基数累计观测。
// 参数说明: 无。
// 返回：饱和uint64计数；不包含SQL失败、未初始化或其它参数拒绝。
func QuotaRejectionsTotal() uint64 {
	return quotaRejections.Load()
}

// frozenTenantQuotas 业务作用：首次组件准备固定空声明，禁止无记账组件运行期间启用配额。
// 参数说明：
// - ctx：原独立准备预算。
// 返回：原进程策略；默认冻结后只能重放同一声明。
func frozenTenantQuotas(ctx context.Context) (*tenantQuotaPolicy, error) {
	if err := requireRoutePreparationScope(ctx); err != nil {
		return nil, err
	}
	if policy := processQuotas.Load(); policy != nil {
		return policy, nil
	}
	return prepareTenantQuotas(ctx, nil)
}

// prepareTenantQuotas 业务作用：串行构建有界完整候选，发布后不因诊断异常撤回记账策略。
// 参数说明：
// - ctx：候选、复制和最终观察共用的原预算。
// - limits：完整精确声明，空声明关闭配额。
// 返回：原冻结策略；失败不替换既有声明，准备位覆盖实际日志责任。
func prepareTenantQuotas(ctx context.Context, limits map[string]uint64) (policy *tenantQuotaPolicy, err error) {
	err = naoutbox_core.ErrInterrupted
	accepted := false
	defer func() {
		if accepted {
			defer quotasPreparing.Store(false)
		}
		observeQuotaPolicy(err)
	}()
	if err := requireRoutePreparationScope(ctx); err != nil {
		return nil, err
	}
	if !quotasPreparing.CompareAndSwap(false, true) {
		return nil, ErrQuotasBusy
	}
	accepted = true
	if len(limits) > naoutbox_core.MaxTenantQuotas {
		return nil, ErrInvalid
	}
	for _, limit := range limits {
		if limit == 0 || limit > 9223372036854775807 {
			return nil, ErrInvalid
		}
	}
	candidate, err := naoutbox_core.NewTenantQuotas(ctx, limits)
	if err != nil {
		if err == naoutbox_core.ErrInvalid {
			return nil, ErrInvalid
		}
		return nil, err
	}
	err = naoutbox_core.ErrInterrupted
	if existing := processQuotas.Load(); existing != nil {
		if !existing.quotas.Equal(candidate) {
			return nil, ErrQuotasFrozen
		}
		return existing, nil
	}
	keys := make([]string, 0, len(limits))
	for tenant := range limits {
		keys = append(keys, strings.Clone(tenant))
	}
	sort.Strings(keys)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	policy = &tenantQuotaPolicy{
		quotas: *candidate,
		keys:   keys,
	}
	// 原子发布先于日志；撤回会使已准备组件在同一进程中按不同集合预留或释放额度。
	processQuotas.Store(policy)
	outboxLogger.Info("PostgreSQL outbox tenant quotas installed", "operation", "tenant_quotas_installed", "tenants", len(keys))
	return policy, nil
}

// observeQuotaPolicy 业务作用：按固定四类来源观察声明拒绝与恢复，不按租户保留诊断状态。
// 参数说明：
// - cause：原准备结果，不输出原始错误或声明。
// 返回：非法ERROR、繁忙/冻结/取消WARN，后续有效准备INFO恢复。
func observeQuotaPolicy(cause error) {
	if cause == nil {
		for i := range quotaPolicyFaults {
			if event := quotaPolicyFaults[i].Recovery(); event.Emit {
				outboxLogger.Info("PostgreSQL tenant quota preparation recovered", "operation", "quota_policy_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		return
	}
	category := 0
	switch cause {
	case ErrQuotasBusy:
		category = 1
	case ErrQuotasFrozen:
		category = 2
	case context.Canceled, context.DeadlineExceeded:
		category = 3
	}
	if event := quotaPolicyFaults[category].Failure(); event.Emit {
		if category == 0 {
			outboxLogger.Error("PostgreSQL tenant quota declaration declined", "operation", "quota_policy_reject", "category", category, "suppressed", event.Suppressed)
		} else {
			outboxLogger.Warn("PostgreSQL tenant quota preparation declined", "operation", "quota_policy_reject", "category", category, "suppressed", event.Suppressed)
		}
	}
}
