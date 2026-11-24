package job

import (
	"context"
	"time"
)

// runFanoutControl 业务作用：节点就绪后按固定间隔运行原生 Fanout 及普通跨槽维护，跟随同一准入和排干生命期。
// 参数说明：
// - ctx：节点工作上下文，强制停止时允许取消当前来源调用。
// 返回：正常停止或首个固定失败；持久未决先保护另一角色并保留节点责任。
func (s *runtimeNodeState) runFanoutControl(ctx context.Context) error {
	timer := time.NewTimer(0)
	defer timer.Stop()
	period := time.Duration(s.profile.description.Config.MinScanIntervalMillis) * time.Millisecond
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
		if err := s.runFanoutControlRound(ctx); err != nil {
			if fanoutMonitorUnsettled(err) {
				s.markRuntimeNodeUnknown()
				return err
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if s.admission.closed() && fanoutControlAdmissionRefused(err) {
				return nil
			}
			return err
		}
		timer.Reset(period)
	}
}

// runFanoutControlRound 业务作用：每轮访问各原分片和各原桶一次，删除优先于普通等待，来源忙碌仅推迟当前坐标。
// 参数说明：
// - ctx：当前实际节点工作责任。
// 返回：一轮有界遍历或首个真实错误。停止后不再为其它坐标开启新轮次。
func (s *runtimeNodeState) runFanoutControlRound(ctx context.Context) error {
	layout := s.profile.description.Layout.Keyspace
	for shard := uint32(0); shard < layout.ShardCount; shard++ {
		if s.admission.closed() || ctx.Err() != nil {
			return ctx.Err()
		}
		if err := s.sweepFanoutControlShard(ctx, shard); err != nil && err != ErrSourceBusy {
			return err
		}
	}
	for bucket := uint32(0); bucket < layout.FanoutBucketCount; bucket++ {
		if s.admission.closed() || ctx.Err() != nil {
			return ctx.Err()
		}
		if err := s.sweepFanoutControlBucket(ctx, bucket); err != nil && err != ErrSourceBusy {
			return err
		}
	}
	return nil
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
	case ErrFanoutMonitorClosed, ErrFanoutRootWatchClosed, ErrFanoutRootFinishClosed, ErrFanoutRootReconcileClosed,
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
