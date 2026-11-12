package nanotify_core

import (
	"context"

	"nasa/nalog"
)

var notificationLogger = nalog.For("nanotify-core")
var registryFaults [2]nalog.EventGate
var directFaults [10]nalog.EventGate

// observeRegistryFailure 业务作用：用固定来源观察非法或重复安装，不展开业务实现或配置。
// 参数说明：
// - category：内部固定的非法实现或重复安装索引。
// 返回：首次及冷却到期输出WARN，其余累计抑制数，不持发布控制锁。
func observeRegistryFailure(category int) {
	if event := registryFaults[category].Failure(); event.Emit {
		notificationLogger.Warn("Notification installation declined", "operation", "notification_install_reject", "category", category, "suppressed", event.Suppressed, "sequence", event.Sequence)
	}
}

// observeRegistryInstalled 业务作用：在永久实现已发布后观察能力生效及先前非法安装的恢复。
// 参数说明: 无。
// 返回：固定INFO，不调用业务实现、不取得关闭权，日志顺序不影响已发布状态。
func observeRegistryInstalled() {
	if event := registryFaults[0].Recovery(); event.Emit {
		notificationLogger.Info("Notification implementation accepted", "operation", "notification_install_recovered", "suppressed", event.Suppressed, "sequence", event.Sequence)
	}
	notificationLogger.Info("Notification implementation installed", "operation", "notification_installed")
}

// observeDirectFailure 业务作用：记录直接投递的固定失败分类，不读取消息、回执或原始失败材料。
// 参数说明：
// - ctx：调用任务元数据，nil只用于拒绝缺失上下文的输入。
// - category：七个稳定失败、未受理、异常退出或非法输入的固定索引。
// 返回：可控超时、限流及拒绝为WARN，其余失败为ERROR；各分类独立限频且不改变业务返回。
func observeDirectFailure(ctx context.Context, category int) {
	if ctx == nil {
		ctx = context.Background()
	}
	if event := directFaults[category].Failure(); event.Emit {
		if category >= int(NotifyTimeout) && category <= int(NotifyRejected) || category == 7 || category == 9 {
			notificationLogger.WarnContext(ctx, "Notification direct delivery declined", "operation", "notification_direct_failed", "category", category, "suppressed", event.Suppressed, "sequence", event.Sequence)
		} else {
			notificationLogger.ErrorContext(ctx, "Notification direct delivery failed", "operation", "notification_direct_failed", "category", category, "suppressed", event.Suppressed, "sequence", event.Sequence)
		}
	}
}

// observeDirectAccepted 业务作用：只在适配器真实返回受理后记录直接投递完成及固定失败窗口恢复。
// 参数说明：
// - ctx：原始调用任务身份，不提取消息内容。
// 返回：恢复和受理INFO，受理不代表最终用户收件，不宣称未安装路径已经发送。
func observeDirectAccepted(ctx context.Context) {
	for category := range directFaults {
		if event := directFaults[category].Recovery(); event.Emit {
			notificationLogger.InfoContext(ctx, "Notification direct delivery recovered", "operation", "notification_direct_recovered", "category", category, "suppressed", event.Suppressed, "sequence", event.Sequence)
		}
	}
	notificationLogger.InfoContext(ctx, "Notification direct delivery accepted", "operation", "notification_direct_accepted")
}
