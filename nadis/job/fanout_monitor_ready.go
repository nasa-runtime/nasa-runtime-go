package job

import "context"

type FanoutReadySweepResult struct {
	Observed           int
	Stale              int
	Woken              int
	Skipped            int
	Reassigned         int
	AwaitingCapability int
	CapacityPending    int
	CapacityReopened   int
}

// SweepReady 业务作用：按桶唤醒当前 Ready 分片，并按根冻结策略收敛普通启动超时。
// 参数说明：
// - ctx：扫描、状态观察与各次实际动作共享的总预算，剩余最多30秒。
// - bucket：原布局的 Fanout 桶。
// 返回：本轮已确认的推进、普通故障或独立容量候选。持久结果不明时关闭本实例的回执与 Ready 准入。
func (m *FanoutMonitor) SweepReady(ctx context.Context, bucket uint32) (result FanoutReadySweepResult, err error) {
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
	layout, snapshot, err := s.scanSweepBucket(ctx, bucket)
	if err != nil {
		return result, err
	}
	for _, candidate := range snapshot.Ready.Entries {
		result.Observed++
		if err := s.sweepReady(ctx, layout, candidate, &result); err != nil {
			return result, err
		}
	}
	return result, nil
}

// sweepReady 业务作用：按实际到期扫描复验该分片的当前 Ready，与容量耗尽及已退出状态分别收敛。
// 参数说明：
// - ctx：本轮未消耗的共同预算。
// - layout：本实例的原布局。
// - candidate：到期 Ready 索引观察的物理位置。
// - result：本轮已确认的动作累计。
// 返回：合法推进或陈旧返回成功，确定畸形或未知写入按原错误交付。
func (s *fanoutMonitorState) sweepReady(ctx context.Context, layout *Layout, candidate FanoutDueEntry, result *FanoutReadySweepResult) error {
	root, shard, err := readSweepCandidate(ctx, layout, candidate)
	if err != nil {
		return err
	}
	if shard == nil || shard.description.State != StateReceived || shard.description.StartVisibleAt != candidate.DueAt {
		result.Stale++
		return nil
	}
	request, err := s.profile.NewFanoutReadyPromotionRequest(root, shard)
	if err != nil {
		return err
	}
	wakeup, wakeErr := s.ready.Promote(ctx, request)
	if wakeup == nil {
		return wakeErr
	}
	value, err := wakeup.Description()
	if err != nil {
		return err
	}
	switch value.Code {
	case "OK":
		result.Woken++
	case "NOT_DUE", "STALE", "STALE_ASSIGNMENT", "STALE_OBSERVATION", "ROOT_CLOSED":
		result.Stale++
		return nil
	case "CAPACITY_EXHAUSTED":
		return s.resolveExhaustedCapacity(ctx, layout, root, request, result)
	case "WAKEUP_EXHAUSTED":
		return s.resolveExhaustedReady(ctx, layout, root, shard, request, result)
	}
	return wakeErr
}

// resolveExhaustedReady 业务作用：将普通唤醒耗尽按原根策略转成跳过、改派或兼容能力等待。
// 参数说明：
// - ctx：本轮观察和持久动作的同一实际预算。
// - layout：监视使用的原布局。
// - root：当前开放根和冻结失败策略。
// - shard：来自该根且未取得新执行权的分片观察。
// - ready：真实耗尽所用的不可变 Ready 请求。
// - result：本轮已被确认的动作累计。
// 返回：普通启动超时的持久进展或原错误，存在容量证据或发生竞争仍由同槽裁决拒绝旧观察。
func (s *fanoutMonitorState) resolveExhaustedReady(ctx context.Context, layout *Layout, root *FanoutRootRecord, shard *FanoutShardRecord, ready *FanoutReadyPromotionRequest, result *FanoutReadySweepResult) error {
	p, policy := s.profile, root.description.FailurePolicy
	if policy == FanoutStrictSnapshot {
		return nil
	}
	// 普通失败证据只属于原分配的启动与心跳，当前桶仍须确认耗尽和退权才能撤换消息。
	if _, err := p.RecordFanoutEvidence(ctx, root, shard); err != nil {
		return err
	}
	if policy == FanoutBestEffort {
		if _, err := p.SkipFanoutReady(ctx, ready); err != nil {
			if err == ErrFanoutSkipStale {
				result.Stale++
				return nil
			}
			return err
		}
		result.Skipped++
		return nil
	}
	snapshot, err := s.compatibleSweepSnapshot(ctx, root)
	if err != nil {
		return err
	}
	request, err := p.NewFanoutReadyFailureRequest(root, ready, snapshot)
	if err != nil {
		return err
	}
	moved, stale, err := s.publishSweepAssignment(ctx, layout, root, request)
	result.recordAssignment(moved, stale)
	return err
}

// resolveExhaustedCapacity 业务作用：为仍在线的容量耗尽分配换兼容目标或重开原等待窗口。
// 参数说明：
// - ctx：同一轮到期检查和实际路由的剩余预算。
// - layout：监视使用的原布局。
// - root：原分片的开放根和 Worker 合同。
// - ready：真实容量耗尽所用的原 Ready 请求。
// - result：本轮已确认的动作计数。
// 返回：已知换目标、重开或待处置，未知写入保持未决。缺少原启动的在线证据时交给失联裁决。
func (s *fanoutMonitorState) resolveExhaustedCapacity(ctx context.Context, layout *Layout, root *FanoutRootRecord, ready *FanoutReadyPromotionRequest, result *FanoutReadySweepResult) error {
	snapshot, err := s.compatibleSweepSnapshot(ctx, root)
	if err != nil {
		return err
	}
	d := ready.state.description
	online := false
	for _, member := range snapshot.state.description.Members {
		if member.NodeIdentity == d.TargetNodeIdentity && member.StartupID == d.TargetStartupID &&
			member.HeartbeatRevision >= d.TargetHeartbeatRevision {
			online = true
			break
		}
	}
	// 在线容量和失联有不同的配额与失败证据。缺少当前启动时，先保留原 Ready 责任。
	if !online {
		result.CapacityPending++
		return nil
	}
	request, err := s.profile.NewFanoutCapacityReassignmentRequest(root, ready, snapshot)
	if err == ErrFanoutReassignmentNoTarget || err == ErrFanoutReassignmentCapacityExhausted {
		return s.reopenSweepCapacity(ctx, ready, result)
	}
	if err != nil {
		return err
	}
	moved, stale, err := s.publishSweepAssignment(ctx, layout, root, request)
	if err == ErrFanoutReassignmentCapacityExhausted {
		return s.reopenSweepCapacity(ctx, ready, result)
	}
	result.recordAssignment(moved, stale)
	return err
}

// reopenSweepCapacity 业务作用：同一在线目标缺少替代或容量配额时，继续当前代次的持久排队责任。
// 参数说明：
// - ctx：本轮实际剩余期限。
// - ready：同一容量耗尽观察，仍须由原槽复验。
// - result：本轮已确认的动作计数。
// 返回：确定重开、陈旧或原执行错误；保持原失败次数和目标进程。
func (s *fanoutMonitorState) reopenSweepCapacity(ctx context.Context, ready *FanoutReadyPromotionRequest, result *FanoutReadySweepResult) error {
	reopened, reopenErr := s.ready.ReopenCapacity(ctx, ready)
	if reopened == nil {
		return reopenErr
	}
	value, err := reopened.Description()
	if err != nil {
		return err
	}
	switch value.Code {
	case "DEFERRED":
		result.CapacityReopened++
	case "STALE", "STALE_ASSIGNMENT", "STALE_OBSERVATION", "ROOT_CLOSED", "NOT_DUE":
		result.Stale++
		return nil
	}
	return reopenErr
}

// recordAssignment 业务作用：保留本轮已经落盘的改派或能力等待，即使后续投递另有结果。
// 参数说明：
// - moved：分片桶已经确认的分配结果。
// - stale：持久观察是否已因其它执行者推进而退出。
// 返回：无直接返回值，累加已确认的动作。
func (result *FanoutReadySweepResult) recordAssignment(moved FanoutReassignmentResult, stale bool) {
	if stale {
		result.Stale++
	}
	if moved.AwaitingCapability {
		result.AwaitingCapability++
	} else if moved.RedisNow > 0 {
		result.Reassigned++
	}
}
