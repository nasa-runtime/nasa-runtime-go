package job

import "context"

// FanoutGCSweepResult 记录本轮回收状态。Completed 只累计最后一批已经删除的根。
type FanoutGCSweepResult struct {
	Observed               int
	Stale                  int
	AwaitingReconciliation int
	AdvanceRequired        int
	Batches                int
	RemovedShards          int
	Completed              int
}

// SweepGC 业务作用：按桶回收已对账并到达原保留期限的 Fanout，每根一轮清理一个有界批次。
// 参数说明：
// - ctx：本轮扫描、复验和实际回收共用的期限，剩余最多30秒。
// - bucket：原布局的 Fanout 桶。
// 返回：本轮已确认的清理与等待事实或首个错误。删除未确认或不完整时关闭本监视实例。
func (m *FanoutMonitor) SweepGC(ctx context.Context, bucket uint32) (result FanoutGCSweepResult, err error) {
	if m == nil || m.state == nil {
		return result, ErrFanoutMonitorInput
	}
	s := m.state
	release, err := s.reserveSweep(ctx)
	if err != nil {
		return result, err
	}
	defer func() {
		release(err)
	}()
	layout, due, err := s.scanSweepBucket(ctx, bucket)
	if err != nil {
		return result, err
	}
	for _, entry := range due.description.GC.Entries {
		result.Observed++
		if err := s.sweepGC(ctx, layout, entry, &result); err != nil {
			return result, err
		}
	}
	return result, nil
}

// sweepGC 业务作用：依据当前根的对账、期限和游标回收同一批分片，保留原完成责任和共享 Stream。
// 参数说明：
// - ctx：本轮剩余实际期限。
// - layout：监视使用的原私有布局。
// - entry：当前 GC 索引给出的候选与原分数。
// - result：本轮已确认的删除和保留计数。
// 返回：一批确定删除、已知等待或原错误。终态根只在最后一批确认后离开原桶。
func (s *fanoutMonitorState) sweepGC(ctx context.Context, layout *Layout, entry FanoutDueRootEntry, result *FanoutGCSweepResult) error {
	root, err := layout.ReadFanoutRoot(ctx, entry.FanoutID)
	if err != nil {
		return err
	}
	// 期限不再匹配时保留当前索引，旧扫描不能回收其它阶段的根。
	if root == nil || root.description.ExpireAt != entry.DueAt {
		result.Stale++
		return nil
	}
	v := root.description
	// 普通根完成的持久对账是删除唯一桶证据的前置条件。
	if v.ReconciledAt == 0 {
		result.AwaitingReconciliation++
		return nil
	}
	if v.ShardTotal == 0 || v.State == FanoutRootCleaned {
		result.AdvanceRequired++
		return nil
	}
	if !fanoutRootTerminalResult(v.State) && v.State != FanoutRootCleaning {
		result.Stale++
		return nil
	}
	batch, err := s.profile.ReadFanoutCleanupBatch(ctx, root)
	var cleaned FanoutCleanupResult
	if err == nil {
		// 同槽批次复验通过后才删除准确的消息与分片；最后一批才删除根和索引。
		cleaned, err = s.profile.CleanupFanoutBatch(ctx, batch)
	} else if err == ErrFanoutTerminalCoordination && (v.State == FanoutRootFailed || v.State == FanoutRootCancelled) {
		// 原生根在提交前结束时可能只有部分物理分片，由原创建范围提供回收证明。
		cleaned, err = s.profile.cleanupNativeFanoutCreation(ctx, *v)
	}
	switch err {
	case nil:
		result.Batches++
		result.RemovedShards += int(cleaned.Deleted)
		if cleaned.Code == "COMPLETED" {
			result.Completed++
		}
	case ErrFanoutCleanupStale, ErrFanoutCleanupNotDue:
		result.Stale++
	case ErrFanoutCleanupNotReconciled:
		result.AwaitingReconciliation++
	case ErrFanoutTerminalCoordination:
		result.AdvanceRequired++
	default:
		return err
	}
	return nil
}
