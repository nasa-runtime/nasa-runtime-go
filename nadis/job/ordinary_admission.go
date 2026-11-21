package job

import (
	"context"
	"sync/atomic"
)

type ordinaryWorkAdmissionKey struct{}

type ordinaryAdmission struct {
	stopped   atomic.Bool
	unsettled atomic.Bool
	done      chan struct{}
}

// close 业务作用：将普通节点所有私有阶段的新准入永久关闭，避免另一阶段在未知发布的日志期间继续进入业务。
// 参数说明: 无。
// 返回：首次关闭发布通知并为true，重复及未装配节点为false；不撤销已受理Handler的续租或真实退出责任。
func (a *ordinaryAdmission) close() bool {
	if a != nil && a.stopped.CompareAndSwap(false, true) {
		close(a.done)
		return true
	}
	return false
}

// closed 业务作用：在原阶段门禁上合取节点的不可逆停止事实，不把本地准入当作Redis权威。
// 参数说明: 无。
// 返回：节点已关闭为真；独立构造的阶段没有共享节点门禁，继续按原owner合同判断。
func (a *ordinaryAdmission) closed() bool {
	return a != nil && a.stopped.Load()
}

// protectOrdinaryUnknown 业务作用：将普通节点实际业务链中的未知领取、续租、完成、延后、根准备、桶创建、分片发布、整批提交、根等待转换、持久投递、接收、分片领取、续租、完成与容量延后、桶取消保护、分片取消动作、取消最终发布、普通根取消收尾、持久对账、载荷回收或受管Fanout领取未收口责任，在底层日志之前发布到共同保护与独立未决账本。
// 参数说明：
// - ctx：节点私有工作链原上下文，取消隔离仍保留同一责任标记；独立公开调用没有此标记。
// - err：原严格解释的固定结局，可能改变任务持久状态的Unknown及已领取未收口责任触发保护，不伪造Raw Unknown。
// 返回：未知先保留待核对再关闭所有新准入，不重放命令、不撤销真实责任或清除已确认回执；元数据注销不能清除此账本。
func protectOrdinaryUnknown(ctx context.Context, err error) {
	if err != ErrRunStartUnknown &&
		err != ErrRunRenewUnknown &&
		err != ErrRunFinishUnknown &&
		err != ErrRunDeferUnknown &&
		err != ErrFanoutRootPrepareUnknown &&
		err != ErrFanoutBeginUnknown &&
		err != ErrFanoutAddShardsUnknown &&
		err != ErrFanoutCommitUnknown &&
		err != ErrFanoutRootWaitingUnknown &&
		err != ErrFanoutDeliveryUnknown && err != ErrFanoutCancelUnknown && err != ErrFanoutCancelApplyUnknown && err != ErrFanoutCancelFinalizationUnknown && err != ErrFanoutRootCancelUnknown &&
		err != ErrFanoutAcceptUnknown && err != ErrFanoutStartUnknown && err != ErrFanoutRenewUnknown && err != ErrFanoutFinishUnknown && err != ErrFanoutCapacityDeferUnknown &&
		err != ErrFanoutHandlerUnsettled &&
		err != ErrFanoutCancelReconciliationUnknown && err != ErrFanoutCancelCleanupUnknown && err != ErrFanoutPhysicalCancelCleanupUnknown && err != ErrFanoutCreatingCancelCleanupUnknown {
		return
	}
	admission, _ := ctx.Value(ordinaryWorkAdmissionKey{}).(*ordinaryAdmission)
	if admission != nil {
		admission.unsettled.Store(true)
		admission.close()
	}
}
