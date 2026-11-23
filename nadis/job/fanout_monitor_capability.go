package job

import (
	"context"
	"slices"
)

// resumeRootCapabilities 业务作用：在根看门轮到当前批次时，恢复可改派的能力等待并按原环形游标公平推进。
// 参数说明：
// - ctx：本轮剩余预算，涵盖兼容快照、同桶改派、投递和移动游标。
// - layout：监视使用的原私有布局。
// - watched：原到期根经过当前看门核对后取得的开放观察。
// - result：本轮已确认的批次和分片进展。
// 返回：已确认改派与游标事实、已知陈旧或原错误。实际动作失败时保留原轮询位置。
func (s *fanoutMonitorState) resumeRootCapabilities(ctx context.Context, layout *Layout, watched FanoutRootWatchDescription, result *FanoutRootSweepResult) error {
	root, err := layout.ReadFanoutRoot(ctx, watched.FanoutID)
	if err != nil {
		return err
	}
	// 看门后如果原根已退出或身份已变化，留给当前终态的对账，旧根观察不再发放下一分配。
	if root == nil || root.description.RootRunID != watched.RootRunID || root.description.RootAttempt != watched.RootAttempt ||
		root.description.RootJobName != watched.RootJobName || root.description.RootScheduleShard != watched.RootScheduleShard ||
		(root.description.State != FanoutRootCommitted && root.description.State != FanoutRootWaitingChildren) {
		result.Stale++
		return nil
	}
	if root.description.FailurePolicy != FanoutReassignOnFailure {
		return nil
	}
	p := s.profile
	batch, err := p.ScanFanoutCapabilityBatch(ctx, root)
	if err == ErrFanoutCapabilityStale {
		result.Stale++
		return nil
	}
	if err != nil {
		return err
	}
	if len(batch.description.Members) != 0 {
		handled, err := s.routeWaitingFanoutBatch(ctx, layout, root, batch, result)
		if err != nil || !handled {
			return err
		}
	}
	// 先处置本轮每个候选，再比较同一原游标推进，防止其它监视器已改变轮询位置时覆盖它。
	_, err = p.AdvanceFanoutCapabilityCursor(ctx, batch)
	if err == ErrFanoutCapabilityStale {
		result.Stale++
		return nil
	}
	if err == nil {
		result.CapabilityBatches++
	}
	return err
}

// routeWaitingFanoutBatch 业务作用：依据原 Worker 的一次完整兼容快照恢复当前批内等待分片，保持物理身份和故障配额。
// 参数说明：
// - ctx：本轮跨槽观察与同槽改派的原期限。
// - layout：原根和后继代次的私有布局。
// - root：包含失败策略与冻结合同的当前开放根。
// - batch：原环形游标读取的当前能力等待候选。
// - result：本轮已确认的等待和改派计数。
// 返回：是否已经逐个处置本批的候选及原错误。缺少相容 Worker 时保留当前游标。
func (s *fanoutMonitorState) routeWaitingFanoutBatch(ctx context.Context, layout *Layout, root *FanoutRootRecord, batch *FanoutCapabilityBatch, result *FanoutRootSweepResult) (bool, error) {
	v := root.description
	binding, err := s.catalog.Resolve(v.WorkerName)
	if err == ErrHandlerNotFound {
		result.MissingWorker++
		return false, nil
	}
	if err != nil {
		return false, err
	}
	state := binding.Declaration.state
	// 同名但修订、Schema 或编码不同的声明没有本根的改派权威。
	if state.description.ContractRevision != v.ContractRevision || state.description.SchemaID != v.SchemaID ||
		!slices.Contains(state.definition.description.Codecs, v.WireCodec) {
		result.MissingWorker++
		return false, nil
	}
	p := s.profile
	snapshot, err := p.ReadFanoutSnapshot(ctx, binding.Declaration, v.WireCodec)
	if err == ErrFanoutSnapshotContract {
		result.CapabilityWaiting += len(batch.description.Members)
		return true, nil
	}
	if err != nil {
		return false, err
	}
	for _, member := range batch.description.Members {
		request, err := p.NewFanoutReassignmentRequest(batch, member.Seq, snapshot)
		if err == ErrFanoutReassignmentNoTarget {
			result.CapabilityWaiting++
			continue
		}
		if err != nil {
			return false, err
		}
		moved, stale, err := s.publishSweepAssignment(ctx, layout, root, request)
		if stale {
			result.Stale++
		}
		if moved.RedisNow > 0 {
			result.CapabilityReassigned++
		}
		if err != nil {
			return false, err
		}
	}
	return true, nil
}
