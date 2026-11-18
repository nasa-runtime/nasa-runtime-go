package job

import (
	"context"
	_ "embed"
	"strings"

	"github.com/redis/go-redis/v9"
)

//go:embed lua/cleanup_physical_cancel_batch.lua
var cleanupPhysicalCancelBatchTemplate string

//go:embed lua/physical_cleanup_control.lua
var physicalCleanupControlScript string

//go:embed lua/physical_cleanup_members.lua
var physicalCleanupMembersScript string
var cleanupPhysicalCancelBatchScript = strings.NewReplacer(
	"-- PHYSICAL_CLEANUP_CONTROL", physicalCleanupControlScript,
	"-- PHYSICAL_CLEANUP_MEMBERS", physicalCleanupMembersScript,
	"-- PHYSICAL_CLEANUP_ORIGINAL_PEEK", markFanoutCancelReconciledScript,
).Replace(cleanupPhysicalCancelBatchTemplate)

// CleanupFanoutPhysicalCancelBatch 业务作用：沿真实已知前批与原固定到期回收连续物理范围，保持规范保护根与共享inbox的全部责任。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原总预算，覆盖规划、真实I/O、解释、defer及日志。
// - request：本私有来源及完整配置下由全物理计划冻结的原连续批次，不能由公开描述或其它取消域替代。
// - previous：后批必须提供同一计划的真实已知前批；同批已知结果仅用于只读采用，首批首次调用为nil。
// 返回：完整本批进度、最终CLEANED或严格只读采用；拒绝不写入，已发送异常整体Unknown并先保护Node。部分不补齐、根不删除、inbox不确认或删除，不重设窗口、清旧未知、自动重发或授予其它来源重入。
func (p *RuntimeProfile) CleanupFanoutPhysicalCancelBatch(ctx context.Context, request *FanoutPhysicalCancelCleanupBatchRequest, previous *FanoutPhysicalCancelCleanupBatchResult) (result *FanoutPhysicalCancelCleanupBatchResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || request.state.cleanup == nil || request.state.cleanup.reconciled == nil || request.state.proof == nil || request.state.proof.batch == nil {
		return nil, ErrFanoutPhysicalCancelCleanupBatchRequest
	}
	plan := request.state
	c := plan.cleanup.reconciled
	// 不同来源或任一配置变化都不能继承原清理权威，后批也不能用公开游标跳过真实前批确认。
	if c.keyspace != s.layout.keyspace || c.config != s.description.Config || c.physical == nil || c.creating != nil || c.absent != nil ||
		plan.proof.batch.keyspace != s.layout.keyspace || plan.proof.batch.config != s.description.Config {
		return nil, ErrFanoutPhysicalCancelCleanupBatchRequest
	}
	v := request.description
	old := plan.cleanup.description
	if v.PlanIntentDigest != plan.intent || v.CleanupIntentDigest != old.IntentDigest || v.RootOrigin != old.RootOrigin ||
		v.Index < 0 || v.Index >= old.BatchCount || v.Start != v.Index*old.BatchSize ||
		v.Count != min(old.BatchSize, old.ShardTotal-v.Start) || v.Count < 1 || len(v.Keys) != 7+2*int(v.Count) {
		return nil, ErrFanoutPhysicalCancelCleanupBatchRequest
	}
	v.Keys = append([]string{}, v.Keys...)
	v.Shards = append([]FanoutCancelShardMetadata{}, v.Shards...)
	r := &FanoutPhysicalCancelCleanupBatchRequest{
		state:       plan,
		description: v,
	}
	var prior *fanoutPhysicalCleanupPrevious
	if previous == nil {
		if v.Index != 0 {
			return nil, ErrFanoutPhysicalCancelCleanupBatchRequest
		}
	} else {
		if previous.description == nil || previous.confirmed == nil || previous.confirmed.plan != plan {
			return nil, ErrFanoutPhysicalCancelCleanupBatchRequest
		}
		pv, known := *previous.description, previous.confirmed
		if (pv.Code != FanoutCancelCleanupOK && pv.Code != FanoutCancelCleanupAdopted) || pv.RefusalCode != 0 ||
			pv.PlanIntentDigest != plan.intent || pv.BatchIntentDigest != known.batch.IntentDigest || pv.Index != known.batch.Index ||
			pv.Start != known.batch.Start || pv.Count != known.batch.Count || pv.NextCursor != pv.Start+pv.Count || pv.ShardTotal != old.ShardTotal ||
			(pv.Index == v.Index && pv.BatchIntentDigest != v.IntentDigest) ||
			(pv.Index != v.Index && (pv.Index+1 != v.Index || pv.NextCursor != v.Start || pv.Completed)) {
			return nil, ErrFanoutPhysicalCancelCleanupBatchRequest
		}
		prior = &fanoutPhysicalCleanupPrevious{
			description: pv,
			confirmed:   known,
		}
	}
	if err = layoutCallContext(ctx); err != nil {
		s.observePhysicalCleanupBatch(nil, err)
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observePhysicalCleanupBatch(nil, ErrSourceBusy)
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
				err = ErrFanoutPhysicalCancelCleanupUnknown
			}
		}
		if sent {
			// 回收保护或载荷释放可能已经发生，先关闭共同准入并保留未决，再进入可能阻塞的最终日志。
			protectOrdinaryUnknown(ctx, err)
		}
		s.observePhysicalCleanupBatch(result, err)
	}()
	keys, args, finalFields, planErr := s.fanoutPhysicalCleanupPacket(r, prior)
	if planErr != nil {
		completed = true
		return nil, ErrFanoutPhysicalCancelCleanupBatchRequest
	}
	s.recoverPhysicalCleanupBatchCapacity()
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
	// 首批复验全部原物理与完整标记，后批复验真实前批控制见证及全量前缀和余项，再进入本批保护。
	sent = true
	raw, commandErr := s.layout.source.client.Eval(ctx, cleanupPhysicalCancelBatchScript, keys, args...).Result()
	if commandErr != nil {
		result, err = nil, ErrFanoutPhysicalCancelCleanupUnknown
	} else {
		result, err = parsePhysicalCleanupBatchReply(raw, r, prior, finalFields)
	}
	completed = true
	return result, err
}
