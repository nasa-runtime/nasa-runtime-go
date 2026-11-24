package job

import "context"

// FanoutLeaseSweepResult 记录本轮观察到的租约及实际完成的撤权。缺少本地 Worker 的开放根计入 MissingWorker。
type FanoutLeaseSweepResult struct {
	Observed           int
	Stale              int
	MissingWorker      int
	Retried            int
	AwaitingCapability int
	Dead               int
	Cancelled          int
}

// SweepLeases 业务作用：按桶撤销已经到期的 Fanout 执行权，并根据原根与 Worker 合同推进后继或终态。
// 参数说明：
// - ctx：扫描、复验和同桶持久操作共用的总预算，剩余最多30秒。
// - bucket：原布局的 Fanout 桶下标。
// 返回：本轮已确认的分片进展或首个错误。未决或不完整的撤权关闭本监视实例的后续准入。
func (m *FanoutMonitor) SweepLeases(ctx context.Context, bucket uint32) (result FanoutLeaseSweepResult, err error) {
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
	_, due, err := s.scanSweepBucket(ctx, bucket)
	if err != nil {
		return result, err
	}
	for _, entry := range due.description.Leases.Entries {
		result.Observed++
		if err := s.sweepLease(ctx, due, entry, &result); err != nil {
			return result, err
		}
	}
	return result, nil
}

// sweepLease 业务作用：只对同一到期观察撤销实际旧执行权，使用 Worker 冻结策略安排下一步。
// 参数说明：
// - ctx：本轮共用的实际剩余期限。
// - due：同布局的真实到期快照，绑定候选的索引、分数和扫描时刻。
// - entry：本次到期的原分片坐标。
// - result：本轮已经确认的动作计数。
// 返回：确定撤权、候选陈旧、当前缺少 Worker 或原错误。取消专用动作保留原取消责任。
func (s *fanoutMonitorState) sweepLease(ctx context.Context, due *FanoutDueSnapshot, entry FanoutDueEntry, result *FanoutLeaseSweepResult) error {
	p := s.profile
	lease, err := p.ReadFanoutRecoveryLease(ctx, due, entry)
	if err == ErrFanoutRecoveryLeaseStale {
		result.Stale++
		return nil
	}
	if err != nil {
		return err
	}
	var definition *Definition
	binding, err := s.resolveSweepWorker(lease.description.WorkerName)
	switch err {
	case nil:
		definition = &Definition{state: binding.Declaration.state.definition}
	case ErrHandlerNotFound:
		// 缺少 Worker 合同时保留开放根的后继责任。已处于取消的根仅可清退崩溃执行者。
		if lease.description.RootState != FanoutRootCancelling {
			result.MissingWorker++
			return nil
		}
	default:
		return err
	}
	// 同桶提交再次核对原租约、旧 owner 与 fence，先撤销旧权威再发布重试或终态。
	outcome, err := p.RecoverFanoutShard(ctx, lease, definition)
	if err == ErrFanoutRecoveryLeaseStale {
		result.Stale++
		return nil
	}
	if err != nil {
		return err
	}
	switch outcome.State {
	case StateReceived:
		result.Retried++
	case StateAwaitingCapability:
		result.AwaitingCapability++
	case StateDead:
		result.Dead++
	case StateCancelled:
		result.Cancelled++
	}
	return nil
}
