package job

import (
	"context"
	_ "embed"
	"strconv"
	"strings"
)

//go:embed lua/finalize_fanout_creating_cancel.lua
var finalizeFanoutCreatingCancelTemplate string

var finalizeFanoutCreatingCancelScript = strings.Replace(
	finalizeFanoutCreatingCancelTemplate,
	"-- CREATING_FINAL_EVIDENCE_READER",
	strings.Replace(
		strings.Replace(readFanoutCreatingCancelFinalizationScript, "-- CREATING_FINALIZATION_STATE_POLICY", "allowCreatingFinalized = adopted", 1),
		"-- CREATING_FINALIZATION_PUBLICATION_POLICY", "allowCreatingFinalized = adopted", 1,
	),
	1,
)

// FinalizeFanoutCreatingCancel 业务作用：复验原完整物理取消与独立缺席证据后发布事件和GC，最后收敛创建取消根，部分发布保留独立责任。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原预算，覆盖确认、真实发送、整体解释、defer及最终日志。
// - request：同私有来源及完整配置的原创建取消最终请求，不以新观察替换原意图或延长期限。
// 返回：完整最终确认、同原意图及全部后置严格采用或确定拒绝；发送后异常沿共同最终发布Unknown先保护Node，不自动重发或清账。不完成普通根、对账或删除数据，也不证明旧Handler已经退出。
func (p *RuntimeProfile) FinalizeFanoutCreatingCancel(ctx context.Context, request *FanoutCreatingCancelFinalizationRequest) (result *FanoutCreatingCancelFinalizationResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || request.state.proof == nil || request.state.proof.publication == nil || request.state.proof.publication.batch == nil {
		return nil, ErrFanoutCreatingCancelFinalizationRequest
	}
	r := request.state
	// 来源和完整配置共同限定批次责任与保留期，不能把另一配置的历史证据带入当前最终发布。
	if r.proof.publication.batch.keyspace != s.layout.keyspace || r.proof.publication.batch.config != s.description.Config {
		return nil, ErrFanoutCreatingCancelFinalizationRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		s.observeFanoutCreatingFinalize(nil, err)
		return nil, err
	}
	if err := (&RuntimeProfile{state: s}).Confirm(ctx); err != nil {
		s.observeFanoutCreatingFinalize(nil, err)
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		s.observeFanoutCreatingFinalize(nil, err)
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutCreatingFinalize(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutCreatingCancelFinalizationRequest
			if sent {
				err = ErrFanoutCancelFinalizationUnknown
			}
		}
		if sent {
			// 完成流或GC可能已经发布，先关闭本地准入并保留未决，再输出诊断，元数据注销不能代替清账。
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeFanoutCreatingFinalize(result, err)
	}()
	s.recoverFanoutCreatingFinalizeCapacity()
	keys, args, planErr := s.fanoutCreatingCancelFinalizationPlan(r)
	if planErr != nil {
		completed = true
		return nil, ErrFanoutCreatingCancelFinalizationRequest
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 全部当前账本、物理控制、原动作和原保护先复验，事件与GC之后才发布根终态，部分状态不能取得完成权威。
	sent = true
	raw, commandErr := s.layout.source.client.Eval(ctx, finalizeFanoutCreatingCancelScript, keys, args...).Result()
	if commandErr != nil {
		result, err = nil, ErrFanoutCancelFinalizationUnknown
	} else {
		result, err = parseFanoutCreatingCancelFinalizationReply(raw, r.proof, s.description.Config)
		if err == nil {
			// 只有完整确认保留原独立私有关联，裸状态、公开副本或拒绝不能形成后续普通根完成材料。
			result.confirmed = r
		}
	}
	completed = true
	return result, err
}

// fanoutCreatingCancelFinalizationPlan 业务作用：把原创建取消最终意图转换为完整当前复验参数与最终坐标，不重新取数或选择另一份历史。
// 参数说明：
// - request：原私有最终请求及全部物理和缺席责任证据。
// 返回：独立7+N键与29+2N参数，包含有界原wire证据；派生或预算不成立拒绝，不访问Redis或重新计时。
func (s *runtimeProfileState) fanoutCreatingCancelFinalizationPlan(request *fanoutCreatingCancelFinalizationRequestState) ([]string, []any, error) {
	proof := request.proof
	if proof.wire == "" || len(proof.wire) > MaxFanoutCancelFinalizationBytes {
		return nil, nil, ErrFanoutCreatingCancelFinalizationRequest
	}
	root := proof.publication.batch.description.Root
	_, args, err := s.fanoutCancelMetadataPlan(root, root.ShardTotal)
	if err != nil {
		return nil, nil, ErrFanoutCreatingCancelFinalizationRequest
	}
	control, err := s.fanoutCreatingPublicationPlan(proof.publication.plan)
	if err != nil {
		return nil, nil, ErrFanoutCreatingCancelFinalizationRequest
	}
	args = append(args,
		control,
		proof.ledger,
		strconv.FormatInt(int64(proof.batchSize), 10),
		strconv.FormatInt(s.description.Config.MinScanIntervalMillis, 10),
		request.arguments[2],
		request.intentDigest,
		proof.wire,
		strconv.FormatInt(s.description.Config.CompletionMaxLen, 10),
	)
	return append([]string(nil), request.keys...), args, nil
}

// parseFanoutCreatingCancelFinalizationReply 业务作用：整体核对独立创建取消终态、原共同账、分类计数和固定保留期限，部分回执不能成为完成证据。
// 参数说明：
// - raw：一次真实最终发布的完整回执，不调用任意对象方法。
// - proof：原私有完整最终观察，限定物理、缺席、全部批次和时间下界。
// - config：原完整配置，限定业务保留期且严格采用不得重新计时。
// 返回：完整确认或单项确定拒绝；未知、畸形、分类、账本或因果时刻不成立整体Unknown，无部分结果。
func parseFanoutCreatingCancelFinalizationReply(raw any, proof *fanoutCreatingCancelFinalizationProofState, config RuntimeConfig) (*FanoutCreatingCancelFinalizationResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 11 {
		return nil, ErrFanoutCancelFinalizationUnknown
	}
	name, ok := fields[0].(string)
	if !ok || len(name) > 32 {
		return nil, ErrFanoutCancelFinalizationUnknown
	}
	code, err := ParseFanoutCancelFinalizationCode(name)
	if err != nil {
		return nil, ErrFanoutCancelFinalizationUnknown
	}
	if code != FanoutCancelFinalizationOK && code != FanoutCancelFinalizationAdopted {
		if len(fields) != 1 {
			return nil, ErrFanoutCancelFinalizationUnknown
		}
		return &FanoutCreatingCancelFinalizationResult{description: &FanoutCreatingCancelFinalizationResultDescription{Code: code}}, ErrFanoutCancelFinalizationRejected
	}
	if len(fields) != 11 {
		return nil, ErrFanoutCancelFinalizationUnknown
	}
	state, stateOK := fields[1].(string)
	ledger, ledgerOK := fields[6].(string)
	event, eventOK := fields[9].(string)
	if !stateOK || state != "CANCELLED" || !ledgerOK || ledger != proof.ledger || !eventOK || !manualFireStreamID(event) {
		return nil, ErrFanoutCancelFinalizationUnknown
	}
	var values [11]int64
	for _, index := range []int{2, 3, 4, 5, 7, 8, 10} {
		text, ok := fields[index].(string)
		if !ok {
			return nil, ErrFanoutCancelFinalizationUnknown
		}
		values[index], err = runRecordInteger(text)
		if err != nil {
			return nil, ErrFanoutCancelFinalizationUnknown
		}
	}
	b := proof.publication.batch.description
	if values[2] != int64(b.Root.ShardTotal) || values[3] != int64(b.CancelledCount) || values[4] != int64(proof.absent) || values[5] != int64(len(proof.actions)) || values[7] < b.RedisNow || values[7] < b.ProtectedAt || values[10] < values[7] || config.FanoutRetentionMillis > MaxPersistentInteger-values[7] || values[8] != values[7]+config.FanoutRetentionMillis {
		return nil, ErrFanoutCancelFinalizationUnknown
	}
	return &FanoutCreatingCancelFinalizationResult{description: &FanoutCreatingCancelFinalizationResultDescription{
		Code:              code,
		State:             FanoutRootCancelled,
		ShardTotal:        int32(values[2]),
		PhysicalCancelled: int32(values[3]),
		AbsentRegistered:  int32(values[4]),
		BatchCount:        int32(values[5]),
		LedgerDigest:      ledger,
		FinishedAt:        values[7],
		ExpireAt:          values[8],
		CompletionID:      event,
		RedisNow:          values[10],
	}}, nil
}
