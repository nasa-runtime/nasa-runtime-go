package job

import "context"

// FanoutRootSweepResult 记录一轮原桶看门及两阶段回填。首投批次和只读采用分别计数，OrdinaryFinished 包含已持久完成的最新采用。
type FanoutRootSweepResult struct {
	Observed                     int
	Watched                      int
	Stale                        int
	OrphansRemoved               int
	AdvanceRequired              int
	MissingRootDefinition        int
	OrdinaryFinished             int
	Reconciled                   int
	CapabilityBatches            int
	CapabilityWaiting            int
	CapabilityReassigned         int
	PendingDelivered             int
	InitialDeliveryBatches       int
	InitialDeliveryAdopted       int
	WaitingHandoffs              int
	MissingWorker                int
	NativeWatchesAdopted         int
	CreationsExpired             int
	NativeCancellationBatches    int
	NativeCancellationsCompleted int
}

// SweepRoots 业务作用：推进同桶到期根看门，接续已提交的普通根交接与待发批次，恢复分片能力等待并对账普通根。
// 参数说明：
// - ctx：本轮观察、普通根回填和桶对账共用的实际期限，剩余最多30秒。
// - bucket：监视实例所属布局内的 Fanout 桶。
// - roots：同一运行实例下的普通任务目录，决定当前节点可以回填的根。nil 时保留根回填责任。
// 返回：本轮已确认的观察、回填及对账或首个错误。需要独立协调的根保留其原控制入口，未知写入关闭本监视实例。
func (m *FanoutMonitor) SweepRoots(ctx context.Context, bucket uint32, roots *HandlerCatalog) (result FanoutRootSweepResult, err error) {
	if m == nil || m.state == nil {
		return result, ErrFanoutMonitorInput
	}
	s := m.state
	if roots != nil && (roots.state == nil || roots.state.profile != s.profile.state) {
		return result, ErrFanoutMonitorInput
	}
	release, err := s.reserveSweep(ctx)
	if err != nil {
		return result, err
	}
	defer func() {
		release(err)
	}()
	layout := &Layout{state: s.profile.state.layout}
	limit := min(uint32(s.profile.state.description.Config.ScanBatchSize), uint32(MaxFanoutDueScanItems))
	due, err := layout.ScanFanoutWatchDue(ctx, bucket, limit)
	if err != nil {
		return result, err
	}
	for _, entry := range due.description.Roots.Entries {
		result.Observed++
		if err := s.sweepRoot(ctx, layout, due, entry, roots, &result); err != nil {
			return result, err
		}
	}
	return result, nil
}

// sweepRoot 业务作用：处置当前根看门，恢复仍开放的能力等待或推进原普通根回填。
// 参数说明：
// - ctx：本轮实际剩余预算。
// - layout：监视使用的原私有布局。
// - due：同一原桶的根看门扫描及时间证据。
// - entry：根身份及原看门分数。
// - roots：本地普通根任务目录，可缺席。
// - result：本轮已确认动作累计。
// 返回：精确看门推进、两阶段回填、陈旧或原错误。
func (s *fanoutMonitorState) sweepRoot(ctx context.Context, layout *Layout, due *FanoutWatchDueSnapshot, entry FanoutDueRootEntry, roots *HandlerCatalog, result *FanoutRootSweepResult) error {
	p := s.profile
	watched, err := p.WatchFanoutRoot(ctx, due, entry)
	if err == ErrFanoutRootWatchRejected && watched.Code == fanoutRootWatchUnpaired {
		if err := s.adoptUnpairedRootWatch(ctx, layout, entry, result); err != nil {
			return err
		}
		// 继续消费同一次快照，当前索引变化时由正常看门脚本保留其它轮次。
		watched, err = p.WatchFanoutRoot(ctx, due, entry)
	}
	if err != nil {
		return err
	}
	switch watched.Code {
	case FanoutRootWatchNotFound:
		result.OrphansRemoved++
		return nil
	case FanoutRootWatchStale:
		result.Stale++
		return nil
	case FanoutRootWatchAdvanceRequired:
		if watched.State == FanoutRootCreating {
			expired, err := s.expireWatchedNativeFanoutCreation(ctx, due.description.Bucket, watched)
			if err != nil {
				return err
			}
			if expired {
				result.CreationsExpired++
				return nil
			}
		}
		if watched.State == FanoutRootCancelling {
			handled, err := s.sweepNativeFanoutCancellation(ctx, layout, watched, result)
			if err != nil || handled {
				return err
			}
		}
		result.AdvanceRequired++
		return nil
	}
	result.Watched++
	if watched.State == FanoutRootCommitted || watched.State == FanoutRootWaitingChildren {
		return s.resumeWatchedFanoutRoot(ctx, layout, watched, result)
	}
	if !fanoutRootTerminalResult(watched.State) || watched.ReconciledAt > 0 {
		return nil
	}
	missingDefinition := roots == nil
	if roots != nil {
		if _, err := roots.Resolve(watched.RootJobName); err != nil {
			if err != ErrHandlerNotFound {
				return err
			}
			missingDefinition = true
		}
	}
	if missingDefinition {
		ordinary, err := layout.ReadRun(ctx, watched.RootScheduleShard, watched.RootRunID)
		if err != nil {
			return err
		}
		// 缺少本地定义时只可确认已经持久完成的原删除结果，保留仍在等待或已换代的普通责任。
		if ordinary == nil || ordinary.description.JobName != watched.RootJobName || ordinary.description.FanoutID != entry.FanoutID ||
			ordinary.description.RootAttempt != watched.RootAttempt ||
			(ordinary.description.State != StateSucceeded && ordinary.description.State != StateFailed && ordinary.description.State != StateCancelled) {
			result.MissingRootDefinition++
			return nil
		}
	}
	terminal, err := p.ReadFanoutTerminal(ctx, entry.FanoutID)
	if err == ErrFanoutTerminalCoordination {
		if missingDefinition {
			result.MissingRootDefinition++
		} else {
			result.AdvanceRequired++
		}
		return nil
	}
	if err != nil {
		return err
	}
	// 缺席或替换后的观察不能使用当前监视所确认的普通任务身份进入回填。
	if terminal == nil || terminal.description.RootJobName != watched.RootJobName ||
		terminal.description.RootRunID != watched.RootRunID || terminal.description.RootAttempt != watched.RootAttempt ||
		terminal.description.RootScheduleShard != watched.RootScheduleShard || terminal.description.State != watched.State {
		result.Stale++
		return nil
	}
	if terminal.description.ReconciledAt > 0 {
		return nil
	}
	if missingDefinition {
		// 只读采用当前删除 fence 内的普通完成后再标记桶；没有本地定义的节点不重发普通完成。
		_, err := p.reconcileFanoutRoot(ctx, terminal, nil)
		if err == errDeletedFanoutResultAbsent {
			result.MissingRootDefinition++
			return nil
		}
		if err == nil {
			result.Reconciled++
		}
		return err
	}
	// 普通槽持久完成后才发布桶对账及原回收期限，避免清理先于唯一结果回填。
	finished, err := p.FinishFanoutRoot(ctx, terminal)
	if err != nil {
		return err
	}
	result.OrdinaryFinished++
	if _, err := p.MarkFanoutRootReconciled(ctx, finished); err != nil {
		return err
	}
	result.Reconciled++
	return nil
}
