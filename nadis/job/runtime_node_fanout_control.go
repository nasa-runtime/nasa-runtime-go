package job

import (
	"context"
	"time"
)

// runFanoutControl 业务作用：节点就绪后运行原生 Fanout、普通跨槽维护和过期登记回收，在同一生命期内有界接续只读故障。
// 参数说明：
// - ctx：节点工作上下文，强制停止时允许取消当前来源调用。
// 返回：正常停止、不可重试错误或预算用完时的实际错误；持久未决先保护另一角色并保留节点责任。
func (s *runtimeNodeState) runFanoutControl(ctx context.Context) error {
	period := time.Duration(s.profile.description.Config.MinScanIntervalMillis) * time.Millisecond
	registryPeriod := time.Duration(s.profile.description.Config.MaxScanIntervalMillis) * time.Millisecond
	var nextRegistryGC time.Time
	return s.runRuntimeSourceControl(ctx, period, "fanout_control", func(ctx context.Context) (bool, error) {
		complete, err := s.runFanoutControlRound(ctx)
		if err == nil && !s.admission.closed() && !time.Now().Before(nextRegistryGC) {
			switch err = s.sweepRuntimeRegistry(ctx); err {
			case nil:
				nextRegistryGC = time.Now().Add(registryPeriod)
			case ErrSourceBusy:
				complete, err = false, nil
			}
		}
		return complete, err
	})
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
	if s.admission.closed() {
		return nil
	}
	// 已提交的超时凭据授予公布责任，无普通角色的接手节点也能补齐桶结果。
	_, err := s.fanoutMonitor.sweepWaiting(ctx, shard, s.fanoutRoots, s.fanoutRoots == nil)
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
