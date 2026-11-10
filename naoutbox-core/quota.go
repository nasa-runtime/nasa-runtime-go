package naoutbox_core

import (
	"context"
	"strings"
)

const (
	MaxTenantQuotas           = 1024
	TenantQuotaExceededReason = "outbox_tenant_quota_exceeded"
)

// TenantQuotas只保存有界不可变的租户在飞上限候选，不安装全局策略或取得账本写入资格。
type TenantQuotas struct {
	state *tenantQuotasState
}

type tenantQuotasState struct {
	limits map[string]uint64
}

type TenantQuotasSnapshot struct {
	Valid         bool
	Enabled       bool
	Tenants       int
	RetainedBytes int
}

// NewTenantQuotas 业务作用：在任何记账副作用前完整校验并冻结有限租户配额声明，供后端按自身数值与事务合同安装。
// 参数说明：
// - ctx：校验、复制及最终观察共用的原准备预算。
// - limits：最多1024个受信租户与uint64上限，调用结束前不得并发修改；0表示禁止新增，未列出表示不限。
// 返回：完整不可变候选，空映射合法且未启用配额；非法、超限或交付前取消不交付，不安装全局配置或修改账本。
func NewTenantQuotas(ctx context.Context, limits map[string]uint64) (*TenantQuotas, error) {
	if ctx == nil || len(limits) > MaxTenantQuotas {
		observeTenantQuotas(false, false)
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		observeTenantQuotas(false, true)
		return nil, err
	}
	// 先验证完整身份集合再保留材料，避免非法声明产生半份策略或保留无界输入引用。
	for tenant := range limits {
		if !validTenant(tenant) {
			observeTenantQuotas(false, false)
			return nil, ErrInvalid
		}
	}
	frozen := make(map[string]uint64, len(limits))
	for tenant, limit := range limits {
		frozen[strings.Clone(tenant)] = limit
	}
	if err := ctx.Err(); err != nil {
		observeTenantQuotas(false, true)
		return nil, err
	}
	policy := &TenantQuotas{state: &tenantQuotasState{limits: frozen}}
	observeTenantQuotas(true, false)
	outboxLogger.Info("outbox tenant quotas frozen", "operation", "tenant_quotas_create", "tenants", len(frozen))
	// 候选尚未安装，最终日志同样消耗原预算，不能把过期准备交付为记账权限。
	if err := ctx.Err(); err != nil {
		observeTenantQuotas(false, true)
		return nil, err
	}
	return policy, nil
}

// LimitOf 业务作用：按原租户精确字节读取冻结上限，区分禁止新增的零上限和未配置的不设限。
// 参数说明：
// - tenant：宿主已认证的原租户身份，仍须满足受信上下文的文本边界。
// 返回：已配置时交付原uint64上限及true，未配置为0和false；无效候选或身份拒绝，不执行额度预留。
func (q *TenantQuotas) LimitOf(tenant string) (uint64, bool, error) {
	if q == nil || q.state == nil || !validTenant(tenant) {
		return 0, false, ErrInvalid
	}
	limit, ok := q.state.limits[tenant]
	return limit, ok, nil
}

// Equal 业务作用：比较两份完整配额声明，供后端接受同内容重放并拒绝运行期更换上限或受限租户。
// 参数说明：
// - other：另一份冻结候选。
// 返回：两个有效映射的全部精确身份和上限一致时true，输入顺序无影响；无效对象始终不等。
func (q *TenantQuotas) Equal(other *TenantQuotas) bool {
	if q == nil || q.state == nil || other == nil || other.state == nil || len(q.state.limits) != len(other.state.limits) {
		return false
	}
	for tenant, limit := range q.state.limits {
		if actual, ok := other.state.limits[tenant]; !ok || actual != limit {
			return false
		}
	}
	return true
}

// Snapshot 业务作用：观察候选有效性、声明数量和有限逻辑保留量，不输出租户或上限材料。
// 参数说明: 无。
// 返回：独立快照；非空映射Enabled为true，包括零上限声明，RetainedBytes只计租户字节与每项8字节数值。
func (q *TenantQuotas) Snapshot() TenantQuotasSnapshot {
	if q == nil || q.state == nil {
		return TenantQuotasSnapshot{}
	}
	bytes := 0
	for tenant := range q.state.limits {
		bytes += len(tenant) + 8
	}
	return TenantQuotasSnapshot{
		Valid:         true,
		Enabled:       len(q.state.limits) != 0,
		Tenants:       len(q.state.limits),
		RetainedBytes: bytes,
	}
}

// String 业务作用：默认格式化保持租户和额度声明私有。
// 参数说明: 无。
// 返回：固定候选类型摘要。
func (q TenantQuotas) String() string {
	return "naoutbox_core.TenantQuotas"
}

// GoString 业务作用：详细格式化同样不展开原配额材料。
// 参数说明: 无。
// 返回：固定安全摘要。
func (q TenantQuotas) GoString() string {
	return q.String()
}
