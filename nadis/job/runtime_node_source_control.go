package job

import (
	"context"
	"time"
)

const (
	runtimeControlMaxRestarts = 5
	runtimeControlRetryWindow = time.Minute
	runtimeControlRetryBase   = 100 * time.Millisecond
	runtimeControlRetryMax    = 5 * time.Second
)

type runtimeControlRetryBudget struct {
	failures [runtimeControlMaxRestarts]time.Time
	count    int
	delay    time.Duration
}

// recordFailure 业务作用：只为滑动窗口内剩余预算安排下一轮观察，避免持续只读故障占用控制面。
// 参数说明：
// - now：本轮真实退出时的本地单调时间。
// 返回：下一轮指数退避及是否首次进入退避，预算耗尽时返回零且不安排重试。
func (b *runtimeControlRetryBudget) recordFailure(now time.Time) (time.Duration, bool) {
	retained := 0
	for _, failure := range b.failures[:b.count] {
		if now.Sub(failure) <= runtimeControlRetryWindow {
			b.failures[retained] = failure
			retained++
		}
	}
	b.count = retained
	if b.count == len(b.failures) {
		return 0, false
	}
	b.failures[b.count] = now
	b.count++
	first := b.delay == 0
	b.delay = min(max(b.delay*2, runtimeControlRetryBase), runtimeControlRetryMax)
	return b.delay, first
}

// runRuntimeSourceControl 业务作用：在节点同一准入下监督一个固定来源控制循环，按周期推进并有限重读。
// 参数说明：
// - ctx：节点工作上下文，强制停止时允许取消正在退出的实际调用。
// - period：完整或因来源暂忙而缩短的轮次之间的正常周期。
// - operation：固定控制动作类别，作为有界日志标签。
// - round：同步承担一轮所有来源与日志责任。完成全部坐标返回 true，来源忙或停止可以保留待办。
// 返回：正常停止、固定失败或预算耗尽时的实际错误，写入未决立即保护共同准入。
func (s *runtimeNodeState) runRuntimeSourceControl(ctx context.Context, period time.Duration, operation string, round func(context.Context) (bool, error)) error {
	timer := time.NewTimer(0)
	defer timer.Stop()
	var budget runtimeControlRetryBudget
	for {
		select {
		case <-s.admission.done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
		// 到期计时器和停止通知可以同时就绪，轮次仍须保有节点准入。
		if s.admission.closed() {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		complete, err := round(ctx)
		if err != nil {
			if fanoutMonitorUnsettled(err) || err == ErrRegistryGCUnknown || err == ErrTombstoneRetirementUnknown || err == ErrCompletionTrimUnknown {
				// 可能已发送持久动作，先封闭全节点新准入并保留未决责任。
				s.markRuntimeNodeUnknown()
				return err
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			readFailure := runtimeSourceControlRetryableRead(err)
			if s.admission.closed() && (runtimeSourceControlAdmissionRefused(err) || readFailure) {
				return nil
			}
			if !readFailure {
				return err
			}
			// 只读调用已真实退出，下轮重新取证，预算耗尽交给节点封闭准入。
			delay, first := budget.recordFailure(time.Now())
			if delay == 0 {
				return err
			}
			if first {
				jobLogger.Warn("RedisJob runtime source control backing off", "source_id", s.profile.layout.source.id,
					"layout_id", s.profile.layout.id, "node_id", s.id, "operation", operation)
			}
			timer.Reset(delay)
			continue
		}
		if complete && budget.delay != 0 {
			// 完整成功只重置连续退避，窗口内历史仍限制间断性失败的重启频率。
			budget.delay = 0
			jobLogger.Info("RedisJob runtime source control recovered", "source_id", s.profile.layout.source.id,
				"layout_id", s.profile.layout.id, "node_id", s.id, "operation", operation)
		}
		timer.Reset(period)
	}
}

// runtimeSourceControlAdmissionRefused 业务作用：识别停止边界前尚未取得新动作的正常准入拒绝。
// 参数说明：
// - err：本轮未继续受理的固定错误。
// 返回：共享准入关闭时可以正常排干的固定拒绝。
func runtimeSourceControlAdmissionRefused(err error) bool {
	switch err {
	case ErrRuntimeNodeStopped, ErrFanoutMonitorClosed, ErrFanoutRootWatchClosed, ErrFanoutRootFinishClosed, ErrFanoutRootReconcileClosed,
		ErrFanoutCapabilityClosed, ErrFanoutReceiptRetryClosed, ErrFanoutReadyPromotionClosed, ErrFanoutRecoveryClosed,
		ErrFanoutCleanupClosed, ErrFanoutReassignmentClosed, ErrFanoutSkipClosed:
		return true
	case ErrFanoutRootWaitingVerification, ErrFanoutDeliveryVerification, ErrFanoutEvidenceRejected:
		// 这些入口沿原公开合同把关闭归入复验拒绝；调用方已确认节点进入排干。
		return true
	default:
		return false
	}
}

// runtimeSourceControlRetryableRead 业务作用：限定受管循环可以重新取证的只读错误，保持写入未决和静态拒绝的保护边界。
// 参数说明：
// - err：本轮已经完整退出的固定错误。
// 返回：仅当相应入口无法交付只读观察且可以按原索引重新观察时为 true。
func runtimeSourceControlRetryableRead(err error) bool {
	switch err {
	case ErrFanoutDueScanRead, ErrRunDueScanRead, ErrMarkedReapRead,
		ErrFanoutRootRead, ErrFanoutShardRead, ErrFanoutInitialDeliveryRead,
		ErrFanoutCancelBatchRead, ErrFanoutRecoveryLeaseRead, errRegistryGCRead,
		ErrDefinitionRead, errTombstoneSelectionRead, errCompletionTrimRead:
		return true
	default:
		return false
	}
}
