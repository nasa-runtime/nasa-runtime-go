package job

import (
	"context"
	"time"
)

const (
	fanoutControlMaxRestarts = 5
	fanoutControlRetryWindow = time.Minute
	fanoutControlRetryBase   = 100 * time.Millisecond
	fanoutControlRetryMax    = 5 * time.Second
)

type fanoutControlRetryBudget struct {
	failures [fanoutControlMaxRestarts]time.Time
	count    int
	delay    time.Duration
}

// recordFailure 业务作用：只为滑动窗口内剩余预算安排下一轮观察，避免持续只读故障占用控制面。
// 参数说明：
// - now：本轮真实退出时的本地单调时间。
// 返回：下一轮指数退避及是否首次进入退避，预算耗尽时返回零且不安排重试。
func (b *fanoutControlRetryBudget) recordFailure(now time.Time) (time.Duration, bool) {
	retained := 0
	for _, failure := range b.failures[:b.count] {
		if now.Sub(failure) <= fanoutControlRetryWindow {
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
	b.delay = min(max(b.delay*2, fanoutControlRetryBase), fanoutControlRetryMax)
	return b.delay, first
}

// runFanoutControl 业务作用：节点就绪后运行原生 Fanout、普通跨槽维护和过期登记回收，在同一生命期内有界接续只读故障。
// 参数说明：
// - ctx：节点工作上下文，强制停止时允许取消当前来源调用。
// 返回：正常停止、不可重试错误或预算用完时的实际错误；持久未决先保护另一角色并保留节点责任。
func (s *runtimeNodeState) runFanoutControl(ctx context.Context) error {
	timer := time.NewTimer(0)
	defer timer.Stop()
	period := time.Duration(s.profile.description.Config.MinScanIntervalMillis) * time.Millisecond
	registryPeriod := time.Duration(s.profile.description.Config.MaxScanIntervalMillis) * time.Millisecond
	var nextRegistryGC time.Time
	var budget fanoutControlRetryBudget
	for {
		select {
		case <-s.admission.done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
		// 到期计时器和停止通知可以同时就绪；轮次仍须保有节点准入。
		if s.admission.closed() {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		complete, err := s.runFanoutControlRound(ctx)
		if err == nil && !s.admission.closed() && !time.Now().Before(nextRegistryGC) {
			switch err = s.sweepRuntimeRegistry(ctx); err {
			case nil:
				nextRegistryGC = time.Now().Add(registryPeriod)
			case ErrSourceBusy:
				complete, err = false, nil
			}
		}
		if err != nil {
			if fanoutMonitorUnsettled(err) || err == ErrRegistryGCUnknown {
				// 可能已发送持久动作，先封闭全节点新准入并保留未决责任。
				s.markRuntimeNodeUnknown()
				return err
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			readFailure := fanoutControlRetryableRead(err)
			if s.admission.closed() && (fanoutControlAdmissionRefused(err) || readFailure) {
				return nil
			}
			if !readFailure {
				return err
			}
			// 只读调用已经真实退出，下轮从原索引重新取证，预算耗尽交给节点封闭准入。
			delay, first := budget.recordFailure(time.Now())
			if delay == 0 {
				return err
			}
			if first {
				jobLogger.Warn("RedisJob fanout control backing off", "source_id", s.profile.layout.source.id,
					"layout_id", s.profile.layout.id, "node_id", s.id, "operation", "fanout_control")
			}
			timer.Reset(delay)
			continue
		}
		if complete && budget.delay != 0 {
			// 完整成功只重置连续退避，仍保留窗口内历史，限制间断性失败的重启频率。
			budget.delay = 0
			jobLogger.Info("RedisJob fanout control recovered", "source_id", s.profile.layout.source.id,
				"layout_id", s.profile.layout.id, "node_id", s.id, "operation", "fanout_control")
		}
		timer.Reset(period)
	}
}

// sweepRuntimeRegistry 业务作用：在同一节点的监督轮次内推进一次登记回收，限制活跃扫描频率和单次登记锁占用。
// 参数说明：
// - parent：当前真实受管工作责任，携带节点准入和未决账。
// 返回：本轮固定结果；来源忙由下一轮接续，未知写入保留原登记事实或待核对责任。
func (s *runtimeNodeState) sweepRuntimeRegistry(parent context.Context) error {
	ctx, cancel := context.WithTimeout(parent, MaxLayoutCallTimeout)
	defer cancel()
	limit := min(uint32(s.profile.description.Config.ScanBatchSize), uint32(MaxRegistryGCExecutors))
	_, err := s.profile.collectRegistryGC(ctx, limit, true)
	return err
}

// runFanoutControlRound 业务作用：每轮访问各原分片和各原桶一次，删除优先于普通等待，来源忙碌仅推迟当前坐标。
// 参数说明：
// - ctx：当前实际节点工作责任。
// 返回：全部坐标可访问时为 true；来源暂忙或停止后未遍历的坐标保留待办，真实错误单独交付。
func (s *runtimeNodeState) runFanoutControlRound(ctx context.Context) (bool, error) {
	layout := s.profile.description.Layout.Keyspace
	complete := true
	for shard := uint32(0); shard < layout.ShardCount; shard++ {
		if s.admission.closed() || ctx.Err() != nil {
			return false, ctx.Err()
		}
		switch err := s.sweepFanoutControlShard(ctx, shard); err {
		case nil:
		case ErrSourceBusy:
			complete = false
		default:
			return false, err
		}
	}
	for bucket := uint32(0); bucket < layout.FanoutBucketCount; bucket++ {
		if s.admission.closed() || ctx.Err() != nil {
			return false, ctx.Err()
		}
		switch err := s.sweepFanoutControlBucket(ctx, bucket); err {
		case nil:
		case ErrSourceBusy:
			complete = false
		default:
			return false, err
		}
	}
	return complete && !s.admission.closed(), ctx.Err()
}

// sweepFanoutControlShard 业务作用：在一个原普通分片内先交付删除责任，再由本地普通声明处理等待到期。
// 参数说明：
// - parent：节点当前受管调用。
// - shard：原布局中的普通分片。
// 返回：当前分片有界处理的固定结果。停止前已取得的结果随实际调用退出。
func (s *runtimeNodeState) sweepFanoutControlShard(parent context.Context, shard uint32) error {
	ctx, cancel := context.WithTimeout(parent, MaxLayoutCallTimeout)
	defer cancel()
	if _, err := s.fanoutMonitor.SweepDeleted(ctx, shard); err != nil {
		return err
	}
	if s.fanoutRoots == nil || s.admission.closed() {
		return nil
	}
	_, err := s.fanoutMonitor.SweepWaiting(ctx, shard, s.fanoutRoots)
	return err
}

// sweepFanoutControlBucket 业务作用：在同一原桶按有限轮次处理根、收件、Ready、租约及原回收。
// 参数说明：
// - parent：节点当前受管调用。
// - bucket：原布局中的 Fanout 桶。
// 返回：各已受理动作的已知结束或首个固定失败，准入关闭时保留尚未受理的原桶责任。
func (s *runtimeNodeState) sweepFanoutControlBucket(parent context.Context, bucket uint32) error {
	ctx, cancel := context.WithTimeout(parent, MaxLayoutCallTimeout)
	defer cancel()
	monitor := s.fanoutMonitor
	sweeps := []func() error{
		func() error {
			_, err := monitor.SweepRoots(ctx, bucket, s.fanoutRoots)
			return err
		},
		func() error {
			_, err := monitor.SweepReceipts(ctx, bucket)
			return err
		},
		func() error {
			_, err := monitor.SweepReady(ctx, bucket)
			return err
		},
		func() error {
			_, err := monitor.SweepLeases(ctx, bucket)
			return err
		},
		func() error {
			_, err := monitor.SweepGC(ctx, bucket)
			return err
		},
	}
	for _, sweep := range sweeps {
		if s.admission.closed() || ctx.Err() != nil {
			return ctx.Err()
		}
		if err := sweep(); err != nil {
			return err
		}
	}
	return nil
}

// fanoutControlAdmissionRefused 业务作用：识别停止边界前尚未取得新动作的正常准入拒绝。
// 参数说明：
// - err：本轮未继续受理的固定错误。
// 返回：共享准入关闭时可以正常排干的固定拒绝。
func fanoutControlAdmissionRefused(err error) bool {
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

// fanoutControlRetryableRead 业务作用：限定受管循环可以重新取证的只读错误，保持写入未决和静态拒绝的保护边界。
// 参数说明：
// - err：本轮已经完整退出的固定错误。
// 返回：仅当相应入口无法交付只读观察且可以按原索引重新观察时为 true。
func fanoutControlRetryableRead(err error) bool {
	switch err {
	case ErrFanoutDueScanRead, ErrRunDueScanRead, ErrMarkedReapRead,
		ErrFanoutRootRead, ErrFanoutShardRead, ErrFanoutInitialDeliveryRead,
		ErrFanoutCancelBatchRead, ErrFanoutRecoveryLeaseRead, errRegistryGCRead:
		return true
	default:
		return false
	}
}
