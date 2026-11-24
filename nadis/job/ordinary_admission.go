package job

import (
	"context"
	"sync/atomic"
)

type ordinaryWorkAdmissionKey struct{}

type ordinaryAdmission struct {
	stopped   atomic.Bool
	unsettled atomic.Bool
	failed    atomic.Bool
	done      chan struct{}
}

// close 业务作用：将装配到同一节点或执行域的私有阶段新准入永久关闭，避免未知发布的日志期间继续进入业务。
// 参数说明: 无。
// 返回：首次关闭发布通知并为true，重复或未装配共同门禁为false；不撤销已受理Handler的续租或真实退出责任。
func (a *ordinaryAdmission) close() bool {
	if a != nil && a.stopped.CompareAndSwap(false, true) {
		close(a.done)
		return true
	}
	return false
}

// closed 业务作用：在原阶段门禁上合取节点或共同执行域的不可逆停止事实，不把本地准入当作Redis权威。
// 参数说明: 无。
// 返回：共同门禁已关闭为真；独立构造的阶段没有共同门禁，继续按原owner合同判断。
func (a *ordinaryAdmission) closed() bool {
	return a != nil && a.stopped.Load()
}

// protectOrdinaryUnknown 业务作用：将普通与Fanout业务链实际Unknown或已领取未收口责任，在底层日志之前分别发布到装配节点及共同执行域的保护账。
// 参数说明：
// - ctx：节点或共同执行域私有工作链原上下文，取消隔离仍保留同一责任标记；独立公开调用没有此标记。
// - err：原严格解释的固定结局。可能改变任务或登记的持久结果未知时，以及已领取未收口时触发保护。
// 返回：未知先保留待核对再关闭所有新准入，不重放命令、不撤销真实责任或清除已确认回执；元数据注销不能清除此账本。
func protectOrdinaryUnknown(ctx context.Context, err error) {
	if !fanoutMonitorUnsettled(err) && err != ErrRunStartUnknown &&
		err != ErrRegistryGCUnknown && err != ErrTombstoneRetirementUnknown && err != ErrCompletionTrimUnknown &&
		err != ErrRunRenewUnknown &&
		err != ErrRunFinishUnknown &&
		err != ErrRunDeferUnknown &&
		err != ErrFanoutRootPrepareUnknown &&
		err != ErrFanoutBeginUnknown &&
		err != ErrFanoutAddShardsUnknown &&
		err != ErrFanoutCommitUnknown &&
		err != ErrFanoutRootWaitingUnknown &&
		err != ErrFanoutRootFinishUnknown && err != ErrFanoutRootReconcileUnknown && err != ErrFanoutCleanupUnknown &&
		err != ErrFanoutRecoveryUnknown && err != ErrFanoutReassignmentUnknown &&
		err != ErrFanoutDeliveryUnknown && err != ErrFanoutCancelUnknown && err != ErrFanoutCancelApplyUnknown && err != ErrFanoutCancelFinalizationUnknown && err != ErrFanoutRootCancelUnknown &&
		err != ErrFanoutAcceptUnknown && err != ErrFanoutStartUnknown && err != ErrFanoutRenewUnknown && err != ErrFanoutFinishUnknown && err != ErrFanoutCapacityDeferUnknown &&
		err != ErrFanoutHandlerUnsettled && err != ErrFanoutInitialDeliveryUnsettled &&
		err != ErrFanoutReceiptRetryUnknown && err != ErrFanoutReadyPromotionUnknown && err != ErrFanoutRootWatchUnknown &&
		err != ErrFanoutCancelReconciliationUnknown && err != ErrFanoutCancelCleanupUnknown && err != ErrFanoutPhysicalCancelCleanupUnknown && err != ErrFanoutCreatingCancelCleanupUnknown {
		return
	}
	// 节点与共同执行域分别保留原责任标记，组合执行不能覆盖宿主在同一次Raw命令上的保护。
	for _, key := range []any{ordinaryWorkAdmissionKey{}, runtimeHandlerAdmissionKey{}} {
		admission, _ := ctx.Value(key).(*ordinaryAdmission)
		if admission != nil {
			admission.unsettled.Store(true)
			admission.close()
		}
	}
}
