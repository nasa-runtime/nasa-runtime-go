package job

import (
	"context"
	"crypto/sha1"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrFanoutCancelReconciliationVerification = errors.New("nadis/job: cancellation reconciliation verification unavailable")
	ErrFanoutCancelReconciliationUnknown      = errors.New("nadis/job: cancellation reconciliation outcome unknown")
)

//go:embed lua/mark_absent_creation_cancel_reconciled.lua
var markAbsentCreationCancelReconciledScript string

// MarkFanoutAbsentCreationCancelReconciled 业务作用：在真实普通根当前完成及全量独立缺席终态内持久标记对账，完整既有标记只读采用。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原总预算，覆盖阶段识别、普通根读取、桶发布、defer及日志。
// - request：同私有来源及完整配置的整桶缺席取消对账请求，不能借其它取消类型或裸终态取得标记权。
// 返回：完整首次标记或同原意图采用，保存首次证明、对账时刻及原expireAt；读取阶段异常不产生持久Unknown。APPLY已发异常先保护Node，不补部分标记、重放命令、清旧未知或执行GC；完整标记采用不要求已按原保留期消失的普通Run重新出现。
func (p *RuntimeProfile) MarkFanoutAbsentCreationCancelReconciled(ctx context.Context, request *FanoutCancelReconciliationRequest) (result *FanoutCancelReconciliationResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || request.state.keyspace != s.layout.keyspace || request.state.config != s.description.Config ||
		request.state.absent == nil || request.state.physical != nil || request.state.creating != nil {
		return nil, ErrFanoutCancelReconciliationRequest
	}
	r := request.state
	if err = layoutCallContext(ctx); err != nil {
		s.observeAbsentCreationReconciliation(nil, err, "marker", false)
		return nil, err
	}
	rootKeys, rootArgs, planErr := s.fanoutCancelReconciliationRootPlan(r)
	if planErr != nil {
		return nil, ErrFanoutCancelReconciliationRequest
	}
	keys, args, planErr := s.absentCreationCancelReconciliationPlan(r)
	if planErr != nil {
		return nil, ErrFanoutCancelReconciliationRequest
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeAbsentCreationReconciliation(nil, ErrSourceBusy, "marker", false)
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
		s.observeAbsentCreationReconciliation(result, err, phase, applied)
	}()
	s.recoverAbsentCreationReconciliationCapacity()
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
	args[36] = strconv.FormatInt(window, 10)
	phase = "peek"
	// 已完整标记是后续持久阶段，先只读复验；未标记时才需要取得普通根的当前证明。
	raw, commandErr := s.layout.source.client.Eval(ctx, markAbsentCreationCancelReconciledScript, keys, args...).Result()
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
	args[28], args[34], args[35], args[36] = "APPLY", strconv.FormatInt(proof.description.RedisNow, 10), proof.description.HandoffDigest, strconv.FormatInt(window, 10)
	phase = "apply"
	// 普通证明之后仍由同次桶Lua复验全部原最终后置，跨槽间隙不能借历史确认跳过准入门禁。
	applied = true
	raw, commandErr = s.layout.source.client.Eval(ctx, markAbsentCreationCancelReconciledScript, keys, args...).Result()
	if commandErr != nil {
		result, err = nil, ErrFanoutCancelReconciliationUnknown
	} else {
		result, err = parseFanoutCancelReconciliationReply(raw, r, proof.description, window)
	}
	completed = true
	return result, err
}

// absentCreationCancelReconciliationPlan 业务作用：保留独立最终28项原材料，再冻结原普通完成历史及当前阶段的十四项门禁。
// 参数说明：
// - r：同私有来源及完整参数、只含整桶缺席原完成链的对账请求。
// 返回：原7+N键及42参数，初始为只读PEEK；纯规划不访问Redis、读取时钟或取得证明窗口。
func (s *runtimeProfileState) absentCreationCancelReconciliationPlan(r *fanoutCancelReconciliationRequestState) ([]string, []any, error) {
	keys, args, err := s.fanoutAbsentCreationCancelFinalizationPlan(r.absent.request.finalized)
	if err != nil || len(args) != 28 {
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

// fanoutReconciliationWindow 业务作用：沿原调用剩余期限限定跨槽证明的新鲜度，不为后续阶段重新取得一段预算。
// 参数说明：
// - ctx：原存活且有界的共同调用上下文。
// 返回：1至30000毫秒的实际剩余预算；取消、缺失或不足一毫秒时拒绝，不读取Redis。
func fanoutReconciliationWindow(ctx context.Context) (int64, error) {
	if err := layoutCallContext(ctx); err != nil {
		return 0, err
	}
	deadline, _ := ctx.Deadline()
	window := time.Until(deadline).Milliseconds()
	if window < 1 || window > 30000 {
		return 0, ErrLayoutContext
	}
	return window, nil
}

// parseFanoutCancelReconciliationReply 业务作用：整体核对持久对账的首次证据、固定保留期及完整结束摘要，不以部分回包授予确认。
// 参数说明：
// - raw：一次真实桶阶段的完整回执，不调用任意对象方法。
// - r：原真实完成链及冻结对账意图。
// - proof：APPLY发送前的实际普通根观察，PEEK为nil。
// - window：APPLY发送前的实际剩余预算，PEEK为零。
// 返回：完整对账结果或单字段固定拒绝；畸形在只读阶段为Verification，APPLY已发则整体Unknown，不自动重发。
func parseFanoutCancelReconciliationReply(raw any, r *fanoutCancelReconciliationRequestState, proof *FanoutCancelReconciliationRootProofDescription, window int64) (*FanoutCancelReconciliationResult, error) {
	failure := ErrFanoutCancelReconciliationVerification
	if proof != nil {
		failure = ErrFanoutCancelReconciliationUnknown
	}
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 8 {
		return nil, failure
	}
	name, ok := fields[0].(string)
	if !ok || len(name) > 32 {
		return nil, failure
	}
	code, err := ParseFanoutCancelReconciliationCode(name)
	if err != nil || code == FanoutCancelReconciliationRootRejected {
		return nil, failure
	}
	if code != FanoutCancelReconciliationOK && code != FanoutCancelReconciliationAdopted {
		if len(fields) != 1 {
			return nil, failure
		}
		return &FanoutCancelReconciliationResult{description: &FanoutCancelReconciliationResultDescription{Code: code}}, ErrFanoutCancelReconciliationRejected
	}
	if len(fields) != 8 || code == FanoutCancelReconciliationOK && proof == nil {
		return nil, failure
	}
	var values [8]int64
	for _, index := range []int{1, 2, 4, 5, 6} {
		text, ok := fields[index].(string)
		if !ok {
			return nil, failure
		}
		value, err := runRecordInteger(text)
		if err != nil || value <= 0 {
			return nil, failure
		}
		values[index] = value
	}
	handoff, ok := fields[3].(string)
	if !ok || r.description.RootConfirmation.ProcessedQueuedRuns == 0 && handoff != "" ||
		r.description.RootConfirmation.ProcessedQueuedRuns > 0 && (len(handoff) != 40 || strings.Trim(handoff, "0123456789abcdef") != "") {
		return nil, failure
	}
	v := r.description
	if values[1] < v.FinalizationRedisNow || values[6] < values[1] || values[2] < v.RootConfirmation.RedisNow || values[2] >= v.RootConfirmation.ExpireAt ||
		values[4] > 30000 || values[5] != v.FinalizationExpireAt ||
		values[2] > values[1] && values[2]-values[1] > r.config.ClockDriftAllowanceMillis ||
		values[1] > values[2] && values[1]-values[2] > r.config.ClockDriftAllowanceMillis+values[4] {
		return nil, failure
	}
	if code == FanoutCancelReconciliationOK && (values[2] != proof.RedisNow || handoff != proof.HandoffDigest || values[4] != window) {
		return nil, failure
	}
	digest, ok := fields[7].(string)
	if !ok || len(digest) != 40 {
		return nil, failure
	}
	material, err := json.Marshal([]string{
		v.IntentDigest, v.RootIntentDigest, v.FinalizationIntentDigest,
		strconv.FormatInt(v.FinalizationFinishedAt, 10), strconv.FormatInt(v.FinalizationExpireAt, 10), v.FinalizationCompletionID,
		strconv.FormatInt(values[1], 10), strconv.FormatInt(values[2], 10), handoff, strconv.FormatInt(values[4], 10),
	})
	if err != nil {
		return nil, failure
	}
	sum := sha1.Sum(material)
	if digest != hex.EncodeToString(sum[:]) {
		return nil, failure
	}
	return &FanoutCancelReconciliationResult{
		description: &FanoutCancelReconciliationResultDescription{
			Code:              code,
			ReconciledAt:      values[1],
			RootObservedAt:    values[2],
			RootHandoffDigest: handoff,
			ProofWindowMillis: values[4],
			ExpireAt:          values[5],
			RedisNow:          values[6],
			EvidenceDigest:    digest,
		},
		confirmed: r,
	}, nil
}
