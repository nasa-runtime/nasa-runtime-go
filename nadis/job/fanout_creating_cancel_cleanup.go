package job

import (
	"context"
	_ "embed"
	"strings"

	"github.com/redis/go-redis/v9"
)

//go:embed lua/cleanup_creating_cancel_batch.lua
var cleanupCreatingCancelBatchTemplate string

//go:embed lua/creating_cleanup_members.lua
var creatingCleanupMembersScript string

var creatingCleanupControlScript = strings.Replace(physicalCleanupControlScript, "local controlMaximumFields = 1280", "local controlMaximumFields = 6144", 1)
var cleanupCreatingCancelBatchScript = strings.NewReplacer(
	"-- CREATING_CLEANUP_CONTROL", creatingCleanupControlScript,
	"-- CREATING_CLEANUP_MEMBERS", creatingCleanupMembersScript,
	"-- CREATING_CLEANUP_ORIGINAL_PEEK", markCreatingCancelReconciledScript,
).Replace(cleanupCreatingCancelBatchTemplate)

// CleanupFanoutCreatingCancelBatch 业务作用：沿真实已知前批和原归属回收原创建取消连续范围，分别保留物理与独立缺席责任，保持规范保护根与共享inbox的全部责任。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原总预算，覆盖规划、真实I/O、解释、defer及日志。
// - request：本私有来源及完整配置下由原创建取消计划冻结的原连续批次，不能由公开描述或其它取消域替代。
// - previous：后批必须提供同一计划的真实已知前批；同批已知结果仅用于只读采用，首批首次调用为nil。
// 返回：完整本批进度、最终CLEANED或严格只读采用；拒绝不写入，已发送异常整体Unknown并先保护Node。部分不补齐、根不删除、inbox不确认或删除，不重设窗口、清旧未知、自动重发或授予其它来源重入。
func (p *RuntimeProfile) CleanupFanoutCreatingCancelBatch(ctx context.Context, request *FanoutCreatingCancelCleanupBatchRequest, previous *FanoutCreatingCancelCleanupBatchResult) (result *FanoutCreatingCancelCleanupBatchResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || request.state.cleanup == nil || request.state.cleanup.reconciled == nil || request.state.proof == nil || request.state.proof.publication == nil || request.state.proof.publication.batch == nil {
		return nil, ErrFanoutCreatingCancelCleanupBatchRequest
	}
	plan := request.state
	c := plan.cleanup.reconciled
	// 不同来源或任一配置变化都不能继承原清理权威，后批也不能用公开游标跳过真实前批确认。
	if c.keyspace != s.layout.keyspace || c.config != s.description.Config || c.creating == nil || c.physical != nil || c.absent != nil || c.description.FinalizationKind != "CREATING" || c.description.RootOrigin != StateFanoutCreating ||
		plan.proof.publication.batch.keyspace != s.layout.keyspace || plan.proof.publication.batch.config != s.description.Config {
		return nil, ErrFanoutCreatingCancelCleanupBatchRequest
	}
	v := request.description
	old := plan.cleanup.description
	if v.PlanIntentDigest != plan.intent || v.CleanupIntentDigest != old.IntentDigest || v.RootOrigin != old.RootOrigin ||
		v.Index < 0 || v.Index >= old.BatchCount || v.Start != v.Index*old.BatchSize ||
		v.Count != min(old.BatchSize, old.ShardTotal-v.Start) || v.Count < 1 || len(v.Keys) != 7+2*int(v.Count) || len(v.Members) != int(v.Count) ||
		v.PhysicalCount < 0 || v.AbsentCount < 0 || v.PhysicalCount+v.AbsentCount != v.Count {
		return nil, ErrFanoutCreatingCancelCleanupBatchRequest
	}
	r := &FanoutCreatingCancelCleanupBatchRequest{
		state:       plan,
		description: v,
	}
	var prior *fanoutCreatingCleanupPrevious
	if previous == nil {
		if v.Index != 0 {
			return nil, ErrFanoutCreatingCancelCleanupBatchRequest
		}
	} else {
		if previous.description == nil || previous.confirmed == nil || previous.confirmed.plan != plan {
			return nil, ErrFanoutCreatingCancelCleanupBatchRequest
		}
		pv, known := *previous.description, previous.confirmed
		if (pv.Code != FanoutCancelCleanupOK && pv.Code != FanoutCancelCleanupAdopted) || pv.RefusalCode != 0 ||
			pv.PlanIntentDigest != plan.intent || pv.BatchIntentDigest != known.batch.IntentDigest || pv.Index != known.batch.Index ||
			pv.Start != known.batch.Start || pv.Count != known.batch.Count || pv.NextCursor != pv.Start+pv.Count || pv.ShardTotal != old.ShardTotal ||
			(pv.Index == v.Index && pv.BatchIntentDigest != v.IntentDigest) ||
			(pv.Index != v.Index && (pv.Index+1 != v.Index || pv.NextCursor != v.Start || pv.Completed)) {
			return nil, ErrFanoutCreatingCancelCleanupBatchRequest
		}
		prior = &fanoutCreatingCleanupPrevious{
			description: pv,
			confirmed:   known,
		}
	}
	if err = layoutCallContext(ctx); err != nil {
		s.observeCreatingCleanupBatch(nil, err)
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeCreatingCleanupBatch(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutCancelCleanupRead
			if sent {
				err = ErrFanoutCreatingCancelCleanupUnknown
			}
		}
		if sent {
			// 回收保护或载荷释放可能已经发生，先关闭共同准入并保留未决，再进入可能阻塞的最终日志。
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeCreatingCleanupBatch(result, err)
	}()
	r.description.Keys = append([]string{}, v.Keys...)
	r.description.Members = append([]FanoutCreatingCancelCleanupMember{}, v.Members...)
	keys, args, finalFields, planErr := s.fanoutCreatingCleanupPacket(r, prior)
	if planErr != nil {
		completed = true
		return nil, ErrFanoutCreatingCancelCleanupBatchRequest
	}
	s.recoverCreatingCleanupBatchCapacity()
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	marker, markerErr := s.layout.source.client.Get(ctx, s.marker).Result()
	if ctx.Err() != nil {
		completed = true
		return nil, ErrLayoutContext
	}
	if markerErr != nil {
		completed = true
		if markerErr == redis.Nil {
			return nil, ErrLayoutUnconfirmed
		}
		return nil, ErrFanoutCancelCleanupRead
	}
	if marker != s.description.Fingerprint {
		completed = true
		return nil, ErrRuntimeProfileMismatch
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 首批复验全部原物理、独立缺席、原创建账与完整标记，后批复验真实前批控制见证及全量前缀和余项，再进入本批保护。
	sent = true
	raw, commandErr := s.layout.source.client.Eval(ctx, cleanupCreatingCancelBatchScript, keys, args...).Result()
	if commandErr != nil {
		result, err = nil, ErrFanoutCreatingCancelCleanupUnknown
	} else {
		result, err = parseCreatingCleanupBatchReply(raw, r, prior, finalFields)
	}
	completed = true
	return result, err
}
