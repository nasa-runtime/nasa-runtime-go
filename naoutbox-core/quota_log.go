package naoutbox_core

import "nasa/nalog"

var tenantQuotaFaults [2]nalog.EventGate

// observeTenantQuotas 业务作用：以固定两类门禁观察声明拒绝和原预算结束，不按租户或上限创建诊断状态。
// 参数说明：
// - valid：完整候选是否满足准备条件。
// - canceled：拒绝是否属于交付前原context结束。
// 返回：非法有限ERROR、取消WARN、后续有效候选INFO恢复；不输出租户、额度、SQL或原错误。
func observeTenantQuotas(valid, canceled bool) {
	if valid {
		for i := range tenantQuotaFaults {
			if event := tenantQuotaFaults[i].Recovery(); event.Emit {
				outboxLogger.Info("outbox tenant quota preparation recovered", "operation", "tenant_quotas_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		return
	}
	category := 0
	if canceled {
		category = 1
	}
	if event := tenantQuotaFaults[category].Failure(); event.Emit {
		if canceled {
			outboxLogger.Warn("outbox tenant quota preparation canceled", "operation", "tenant_quotas_reject", "category", category, "suppressed", event.Suppressed)
		} else {
			outboxLogger.Error("outbox tenant quota declaration declined", "operation", "tenant_quotas_reject", "category", category, "suppressed", event.Suppressed)
		}
	}
}
