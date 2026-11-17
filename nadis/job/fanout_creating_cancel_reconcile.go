package job

import (
	"context"
	_ "embed"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"
)

//go:embed lua/mark_creating_cancel_reconciled.lua
var markCreatingCancelReconciledTemplate string

var markCreatingCancelReconciledScript = strings.Replace(
	markCreatingCancelReconciledTemplate,
	"-- CREATING_RECONCILIATION_FINAL_READER",
	strings.Replace(
		strings.Replace(verifyFanoutCreatingCancelRootScript,
			"-- CANCELLATION_RECONCILIATION_WATCH_POLICY",
			"expectedWatchAt = reconciliationWatchAt or nextWatchAt", 1),
		"-- CREATING_RECONCILIATION_PUBLICATION_POLICY",
		"allowCreatingReconciled = reconciliationCompleted", 1),
	1,
)

// MarkFanoutCreatingCancelReconciled 业务作用：在真实普通根当前完成及完整物理与独立缺席终态内持久标记对账，完整既有标记只读采用。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原总预算，覆盖阶段识别、普通根读取、桶发布、defer及日志。
// - request：同私有来源及完整配置的原Add计划创建取消对账请求，不能借其它取消类型或裸终态取得标记权。
// 返回：完整首次标记或同原意图采用，保存首次证明、对账时刻及原expireAt；读取阶段异常不产生持久Unknown。APPLY已发异常先保护Node，不补部分标记、重放命令、清旧未知或执行GC；完整标记采用不要求已按原保留期消失的普通Run重新出现。
func (p *RuntimeProfile) MarkFanoutCreatingCancelReconciled(ctx context.Context, request *FanoutCancelReconciliationRequest) (result *FanoutCancelReconciliationResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || request.state.keyspace != s.layout.keyspace || request.state.config != s.description.Config ||
		request.state.creating == nil || request.state.physical != nil || request.state.absent != nil {
		return nil, ErrFanoutCancelReconciliationRequest
	}
	r := request.state
	if err = layoutCallContext(ctx); err != nil {
		s.observeCreatingReconciliation(nil, err, "marker", false)
		return nil, err
	}
	rootKeys, rootArgs, planErr := s.fanoutCancelReconciliationRootPlan(r)
	if planErr != nil {
		return nil, ErrFanoutCancelReconciliationRequest
	}
	keys, args, planErr := s.creatingCancelReconciliationPlan(r)
	if planErr != nil {
		return nil, ErrFanoutCancelReconciliationRequest
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeCreatingReconciliation(nil, ErrSourceBusy, "marker", false)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, applied := false, false
	phase := "marker"
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutCancelReconciliationVerification
			if applied {
				err = ErrFanoutCancelReconciliationUnknown
			}
		}
		if applied {
			// APPLY可能已保存部分或完整对账事实，保护必须先于日志，元数据退出和后续采用不能清除旧责任。
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeCreatingReconciliation(result, err, phase, applied)
	}()
	s.recoverCreatingReconciliationCapacity()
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
		return nil, ErrFanoutCancelReconciliationVerification
	}
	if marker != s.description.Fingerprint {
		completed = true
		return nil, ErrRuntimeProfileMismatch
	}
	window, windowErr := fanoutReconciliationWindow(ctx)
	if windowErr != nil {
		completed = true
		return nil, windowErr
	}
	args[len(args)-6] = strconv.FormatInt(window, 10)
	phase = "peek"
	// 已完整标记是后续持久阶段，先只读复验；未标记时才需要取得普通根的当前证明。
	raw, commandErr := s.layout.source.client.Eval(ctx, markCreatingCancelReconciledScript, keys, args...).Result()
	if commandErr != nil {
		completed = true
		if ctx.Err() != nil {
			return nil, ErrLayoutContext
		}
		return nil, ErrFanoutCancelReconciliationVerification
	}
	fields, ok := raw.([]any)
	needRoot := ok && len(fields) == 1 && fields[0] == "NEED_ROOT_PROOF"
	if !needRoot {
		result, err = parseFanoutCancelReconciliationReply(raw, r, nil, 0)
		completed = true
		return result, err
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	phase = "root"
	raw, commandErr = s.layout.source.client.Eval(ctx, readFanoutCancelReconciliationRootScript, rootKeys, rootArgs...).Result()
	if commandErr != nil {
		completed = true
		if ctx.Err() != nil {
			return nil, ErrLayoutContext
		}
		return nil, ErrFanoutCancelReconciliationVerification
	}
	proof, readErr := parseFanoutCancelReconciliationRoot(raw, r)
	if readErr != nil {
		completed = true
		if readErr == ErrFanoutCancelReconciliationRejected && proof != nil {
			return &FanoutCancelReconciliationResult{description: &FanoutCancelReconciliationResultDescription{
				Code:            FanoutCancelReconciliationRootRejected,
				RootRefusalCode: proof.description.Code,
			}}, ErrFanoutCancelReconciliationRejected
		}
		return nil, ErrFanoutCancelReconciliationVerification
	}
	window, windowErr = fanoutReconciliationWindow(ctx)
	if windowErr != nil {
		completed = true
		return nil, windowErr
	}
	args[len(args)-14], args[len(args)-8], args[len(args)-7], args[len(args)-6] = "APPLY", strconv.FormatInt(proof.description.RedisNow, 10), proof.description.HandoffDigest, strconv.FormatInt(window, 10)
	phase = "apply"
	// 普通证明之后仍由同次桶Lua复验全部原最终后置，跨槽间隙不能借历史确认跳过准入门禁。
	applied = true
	raw, commandErr = s.layout.source.client.Eval(ctx, markCreatingCancelReconciledScript, keys, args...).Result()
	if commandErr != nil {
		result, err = nil, ErrFanoutCancelReconciliationUnknown
	} else {
		result, err = parseFanoutCancelReconciliationReply(raw, r, proof.description, window)
	}
	completed = true
	return result, err
}

// creatingCancelReconciliationPlan 业务作用：保留原计划独立最终的全部材料，再冻结原普通完成历史及当前阶段的十四项门禁。
// 参数说明：
// - r：同私有来源及完整参数、只含原Add计划创建取消完成链的对账请求。
// 返回：原7+N键及43+2N参数，初始为只读PEEK；纯规划不访问Redis、读取时钟或取得证明窗口。
func (s *runtimeProfileState) creatingCancelReconciliationPlan(r *fanoutCancelReconciliationRequestState) ([]string, []any, error) {
	keys, args, err := s.fanoutCreatingCancelFinalizationPlan(r.creating.request.finalized)
	if err != nil || len(args) != 29+2*int(r.creating.beginning.description.ShardTotal) {
		return nil, nil, ErrFanoutCancelReconciliationRequest
	}
	v := r.description
	ack := v.RootConfirmation
	args = append(args,
		"PEEK",
		v.IntentDigest,
		v.RootIntentDigest,
		strconv.FormatInt(ack.RedisNow, 10),
		strconv.FormatInt(ack.ExpireAt, 10),
		strconv.FormatInt(ack.ProcessedQueuedRuns, 10),
		"0",
		"",
		"1",
		strconv.FormatInt(r.config.ClockDriftAllowanceMillis, 10),
		strconv.FormatInt(v.FinalizationFinishedAt, 10),
		strconv.FormatInt(v.FinalizationExpireAt, 10),
		v.FinalizationCompletionID,
		strconv.FormatInt(v.FinalizationRedisNow, 10),
	)
	return keys, args, nil
}
