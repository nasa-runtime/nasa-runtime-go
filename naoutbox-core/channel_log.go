package naoutbox_core

import "nasa/nalog"

var channelRouteFaults [2]nalog.EventGate

// observeChannelRoutes 业务作用：以固定两类门禁观察声明无效和原预算取消，不按类型或lane分配日志状态。
// 参数说明：
// - valid：完整候选是否已满足准备条件。
// - canceled：失败是否属于交付前原context结束。
// 返回：配置拒绝有限ERROR、准备取消WARN、后续有效声明INFO恢复；不记录映射、SQL或原错误。
func observeChannelRoutes(valid, canceled bool) {
	if valid {
		for i := range channelRouteFaults {
			if event := channelRouteFaults[i].Recovery(); event.Emit {
				outboxLogger.Info("outbox channel route preparation recovered", "operation", "channel_routes_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		return
	}
	category := 0
	if canceled {
		category = 1
	}
	if event := channelRouteFaults[category].Failure(); event.Emit {
		if canceled {
			outboxLogger.Warn("outbox channel route preparation canceled", "operation", "channel_routes_reject", "category", category, "suppressed", event.Suppressed)
		} else {
			outboxLogger.Error("outbox channel route declaration declined", "operation", "channel_routes_reject", "category", category, "suppressed", event.Suppressed)
		}
	}
}
