package napp

import (
	"context"
	"time"

	"nasa/nalog"
	notify "nasa/nanotify-core"
)

var notificationDeliveryInputFault nalog.EventGate

// Deliver 业务作用：对原引用目录中的已领取消息执行有限同步投递，仅凭显式安全证据在同一总预算内重试。
// 参数说明：
// - ctx：通知宿主投递总预算与任务身份，和计划最大期限共同限制全部尝试及退避，不得在SQL完成路径同步等待。
// - envelope：宿主持有接收责任的原队列消息，所有副本只能处理一次，宿主仍负责队列及并发容量。
// 返回：真实调用和全部defer退出后的唯一投递报告；缺少实现时一次忽略且Observed为false。非法目录或重复消息为固定错误，渠道失败只在报告和指标中分类，不改变SQL事实；原panic/Goexit传播且记录Panic，不创建worker或提前放弃未退出代码。
func (d *NotificationProviderDirectory) Deliver(ctx context.Context, envelope notify.Envelope) (report notify.DeliveryReport, err error) {
	if ctx == nil || d == nil || d.state == nil {
		observeNotificationDeliveryRejection(nil, ctx)
		return report, ErrNotificationRegistryInvalid
	}
	state := d.state
	providerID, err := envelope.ProviderID()
	if err != nil {
		observeNotificationDeliveryRejection(state, ctx)
		return report, err
	}
	// 先捕获原冻结目录及唯一渠道引用，宿主context回调或后续进程初始化不能把重试改投其它实现。
	provider, err := (&NotificationProviderDirectory{state: state}).Resolve(providerID)
	if err != nil {
		observeNotificationDeliveryRejection(state, ctx)
		return report, err
	}
	if provider == nil {
		err := notify.IgnoreDelivery(envelope)
		if err != nil {
			observeNotificationDeliveryRejection(state, ctx)
		}
		return report, err
	}
	settings := state.dispatcher
	deadline := time.Now().Add(time.Duration(settings.DeliveryTimeoutMilliseconds) * time.Millisecond)
	finished := false
	defer func() {
		if !finished {
			// 观察层已经在真实展开后发布Panic和归还在途，此处只记录固定诊断，不接触异常正文。
			observeNotificationDelivery(state, ctx, notify.DeliveryPanic)
		}
	}()
	report, err = notify.ObserveDelivery(ctx, envelope, func(original context.Context, message notify.Notification) notify.DeliveryOutcome {
		budget, cancel := context.WithDeadline(original, deadline)
		defer cancel()
		effective := deadline
		if inherited, ok := budget.Deadline(); ok && inherited.Before(effective) {
			effective = inherited
		}
		return deliverNotificationWithinBudget(budget, effective, provider, message, settings)
	})
	finished = true
	if err == nil && report.Observed {
		observeNotificationDelivery(state, ctx, report.Outcome)
	} else if err != nil {
		observeNotificationDeliveryRejection(state, ctx)
	}
	return report, err
}

// deliverNotificationWithinBudget 业务作用：用同一渠道和绝对期限执行有限尝试，未知发送结果禁止重发。
// 参数说明：
// - ctx：已建立的有限投递context，取消只请求适配器协作退出。
// - deadline：从开始投递起冻结的绝对预算，不按尝试重置。
// - provider：原目录解析时冻结的共享业务实现。
// - message：已裁决只读有界消息，不包含数据库绑定参数。
// - settings：原计划完整有限预算，不在运行时读取新配置。
// 返回：十种固定最终结果之一，回执false记Rejected，失败仅Safe可重试；超时或取消仍等待同步调用及其defer实际退出后交付，不格式化回执或原始失败材料。
func deliverNotificationWithinBudget(ctx context.Context, deadline time.Time, provider notify.Notifier, message notify.Notification, settings notify.DispatcherConfig) notify.DeliveryOutcome {
	backoff := time.Duration(settings.RetryInitialBackoffMilliseconds) * time.Millisecond
	maximum := time.Duration(settings.RetryMaxBackoffMilliseconds) * time.Millisecond
	for attempt := 0; attempt < settings.MaxAttempts; attempt++ {
		if interrupted, outcome := notificationDeliveryInterrupted(ctx, deadline); interrupted {
			return outcome
		}
		receipt, failure := provider.Notify(ctx, message)
		// 适配器真实退出后再复验总预算，迟到回执不能开放下一次尝试或把已耗尽预算记为及时接受。
		if interrupted, outcome := notificationDeliveryInterrupted(ctx, deadline); interrupted {
			return outcome
		}
		if failure == nil {
			if receipt.Accepted {
				return notify.DeliveryAccepted
			}
			return notify.DeliveryRejected
		}
		outcome := notify.DeliveryOutcomeForErrorKind(failure.Kind())
		safety, retryAfter := failure.Retry()
		if safety != notify.RetrySafe || attempt+1 >= settings.MaxAttempts {
			return outcome
		}
		pause := backoff
		if retryAfter != nil && *retryAfter > pause {
			pause = *retryAfter
		}
		if pause >= time.Until(deadline) {
			// 服务要求的最小等待不能缩短；已超剩余预算则保持最后失败，不构造巨大计时器或盲目重发。
			return outcome
		}
		if !waitNotificationRetry(ctx, pause) {
			_, interrupted := notificationDeliveryInterrupted(ctx, deadline)
			return interrupted
		}
		backoff = min(backoff*2, maximum)
	}
	return notify.DeliveryOther
}

// notificationDeliveryInterrupted 业务作用：复验统一期限与取消，不因计时器调度延迟在绝对预算之后再发送。
// 参数说明：
// - ctx：原投递有限context，不访问渠道错误。
// - deadline：被冻结的最大绝对时刻。
// 返回：期限耗尽为Timeout，其它取消为Shutdown；尚有效时false，不终止同步适配器或释放实际在途。
func notificationDeliveryInterrupted(ctx context.Context, deadline time.Time) (bool, notify.DeliveryOutcome) {
	err := ctx.Err()
	if err == context.DeadlineExceeded || !time.Now().Before(deadline) {
		return true, notify.DeliveryTimeout
	}
	if err != nil {
		return true, notify.DeliveryShutdown
	}
	return false, notify.DeliveryInvalid
}

// waitNotificationRetry 业务作用：在同一总预算内执行安全退避，不创建失去监督的投递任务。
// 参数说明：
// - ctx：覆盖所有尝试的原有限投递预算。
// - pause：已经确认小于剩余预算且满足服务最小等待的正时长。
// 返回：完整等待结束为true，预算取消为false；计时器在本次同步等待退出时停止。
func waitNotificationRetry(ctx context.Context, pause time.Duration) bool {
	timer := time.NewTimer(pause)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// observeNotificationDelivery 业务作用：只在同步渠道及defer真实退出后观察有限投递终态，不输出消息、回执或原始异常。
// 参数说明：
// - state：原冻结目录，每种固定结果独立限频。
// - ctx：宿主原任务身份，不重新解释消息中的文本。
// - outcome：实际唯一投递终态，已由观察层及预算裁决。
// 返回：接受及恢复INFO，可控超时、不可用、限流、拒绝和停止WARN，其余ERROR；日志不持登记或队列控制锁。
func observeNotificationDelivery(state *notificationDirectoryState, ctx context.Context, outcome notify.DeliveryOutcome) {
	if event := state.deliveryRejections.Recovery(); event.Emit {
		applicationLogger.InfoContext(ctx, "Notification delivery admission recovered", "operation", "notification_delivery_admission_recovered", "version", state.version, "suppressed", event.Suppressed)
	}
	if event := notificationDeliveryInputFault.Recovery(); event.Emit {
		applicationLogger.InfoContext(ctx, "Notification delivery input recovered", "operation", "notification_delivery_input_recovered", "suppressed", event.Suppressed)
	}
	if outcome == notify.DeliveryAccepted {
		for category := range state.deliveryFaults {
			if event := state.deliveryFaults[category].Recovery(); event.Emit {
				applicationLogger.InfoContext(ctx, "Notification delivery recovered", "operation", "notification_delivery_recovered", "version", state.version, "category", category, "suppressed", event.Suppressed)
			}
		}
		applicationLogger.InfoContext(ctx, "Notification delivery accepted", "operation", "notification_delivery_accepted", "version", state.version)
		return
	}
	if event := state.deliveryFaults[outcome-1].Failure(); event.Emit {
		if outcome >= notify.DeliveryTimeout && outcome <= notify.DeliveryRejected || outcome == notify.DeliveryShutdown {
			applicationLogger.WarnContext(ctx, "Notification delivery declined", "operation", "notification_delivery_failed", "version", state.version, "outcome", outcome.String(), "suppressed", event.Suppressed)
		} else {
			applicationLogger.ErrorContext(ctx, "Notification delivery failed", "operation", "notification_delivery_failed", "version", state.version, "outcome", outcome.String(), "suppressed", event.Suppressed)
		}
	}
}

// observeNotificationDeliveryRejection 业务作用：有限观察未取得投递资格的非法、目录外或重复消息，不制造渠道投递指标。
// 参数说明：
// - state：已经捕获的原目录，nil使用固定输入来源门禁。
// - ctx：原任务身份，nil只用于非法上下文诊断。
// 返回：首次和冷却到期WARN，原目录后续真实投递时报告恢复及抑制数；不展开消息、目录或错误材料。
func observeNotificationDeliveryRejection(state *notificationDirectoryState, ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	gate := &notificationDeliveryInputFault
	version := uint64(0)
	if state != nil {
		gate = &state.deliveryRejections
		version = state.version
	}
	if event := gate.Failure(); event.Emit {
		applicationLogger.WarnContext(ctx, "Notification delivery admission declined", "operation", "notification_delivery_rejected", "version", version, "suppressed", event.Suppressed)
	}
}
