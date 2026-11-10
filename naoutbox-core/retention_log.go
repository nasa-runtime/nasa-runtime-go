package naoutbox_core

import "nasa/nalog"

var retentionPolicyFaults [2]nalog.EventGate

// observeRetentionPolicy 业务作用：用固定两类来源观察保留声明拒绝和恢复，不按批准标识建立状态。
// 参数说明：
// - valid：是否完成本次有效准备。
// - canceled：是否被原准备预算取消。
// 返回：非法ERROR、取消WARN、恢复INFO；不记录批准材料或原错误。
func observeRetentionPolicy(valid, canceled bool) {
	if valid {
		for i := range retentionPolicyFaults {
			if event := retentionPolicyFaults[i].Recovery(); event.Emit {
				outboxLogger.Info("outbox retention policy preparation recovered", "operation", "retention_policy_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		return
	}
	category := 0
	if canceled {
		category = 1
	}
	if event := retentionPolicyFaults[category].Failure(); event.Emit {
		if canceled {
			outboxLogger.Warn("outbox retention policy preparation canceled", "operation", "retention_policy_reject", "category", category, "suppressed", event.Suppressed)
		} else {
			outboxLogger.Error("outbox retention policy declaration declined", "operation", "retention_policy_reject", "category", category, "suppressed", event.Suppressed)
		}
	}
}
