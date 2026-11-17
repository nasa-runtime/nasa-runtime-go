package job

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"strconv"
)

const MaxFanoutCancelFinalizationBytes = 32 * 1024 * 1024

var (
	ErrFanoutCancelFinalizationRejected = errors.New("nadis/job: fanout cancellation final publication refused")
	ErrFanoutCancelFinalizationUnknown  = errors.New("nadis/job: fanout cancellation final publication outcome unknown")
)

//go:embed lua/finalize_fanout_cancel.lua
var finalizeFanoutCancelScript string

// FinalizeFanoutCancel 业务作用：复验原全量终态证据后先发布完成事件与GC，最后持久收敛取消根，部分发布不自动补齐。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原预算，覆盖确认、真实发送、完整解释、defer和最终日志。
// - request：本profile同私有Keyspace及完整参数的原冻结最终请求，不以新观察替换原意图或延长期限。
// 返回：完整最终确认、同原意图及全部后置严格采用或确定拒绝；已发后异常整体Unknown并先保护Node，不自动重发或清账。不完成普通根、不标记对账或删除数据，也不证明所有旧Handler已真实退出。
func (p *RuntimeProfile) FinalizeFanoutCancel(ctx context.Context, request *FanoutCancelFinalizationRequest) (result *FanoutCancelFinalizationResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || request.state.proof == nil || request.state.proof.batch == nil {
		return nil, ErrFanoutCancelFinalizationRequest
	}
	r := request.state
	if r.proof.batch.keyspace != s.layout.keyspace || r.proof.batch.config != s.description.Config {
		return nil, ErrFanoutCancelFinalizationRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		s.observeFanoutCancelFinalize(nil, err)
		return nil, err
	}
	if err := (&RuntimeProfile{state: s}).Confirm(ctx); err != nil {
		s.observeFanoutCancelFinalize(nil, err)
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		s.observeFanoutCancelFinalize(nil, err)
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutCancelFinalize(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutCancelFinalizationRequest
			if sent {
				err = ErrFanoutCancelFinalizationUnknown
			}
		}
		if sent {
			// 根可能仍受保护而事件或GC已经发布，先保留独立未决并关闭准入，不能由后续日志或元数据注销清账。
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeFanoutCancelFinalize(result, err)
	}()
	s.recoverFanoutCancelFinalizeCapacity()
	keys, args, planErr := s.fanoutCancelFinalizationPlan(r)
	if planErr != nil {
		completed = true
		return nil, ErrFanoutCancelFinalizationRequest
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 全量历史材料不能直接授予当前完成权，脚本在首写前重验所有根、分片与索引，并将最终状态放在事件和GC之后。
	sent = true
	raw, commandErr := s.layout.source.client.Eval(ctx, finalizeFanoutCancelScript, keys, args...).Result()
	if commandErr != nil {
		result, err = nil, ErrFanoutCancelFinalizationUnknown
	} else {
		result, err = parseFanoutCancelFinalizationReply(raw, r.proof.batch.description, r.proof.batch.config)
		if err == nil {
			// 只有完整最终确认才保留原私有来源与意图，公开描述或确定拒绝不能被后续普通根请求当作完成证明。
			result.confirmed = r
		}
	}
	completed = true
	return result, err
}

// fanoutCancelFinalizationPlan 业务作用：将原完整最终请求转换为同桶有序键与固定参数，不重新取数或选择其它证据。
// 参数说明：
// - request：本来源原不可变最终意图、全量证明和完整配置。
// 返回：独立键和25参数，控制JSON不超过32MiB；派生或预算失败拒绝，不访问Redis或修改期限。
func (s *runtimeProfileState) fanoutCancelFinalizationPlan(request *fanoutCancelFinalizationRequestState) ([]string, []any, error) {
	v, err := (&FanoutCancelFinalizationProof{state: request.proof}).Description()
	if err != nil {
		return nil, nil, ErrFanoutCancelFinalizationRequest
	}
	body, err := json.Marshal(v)
	if err != nil || len(body) > MaxFanoutCancelFinalizationBytes {
		return nil, nil, ErrFanoutCancelFinalizationRequest
	}
	_, protection, err := s.fanoutCancelPlan(v.Batch.Root, v.Batch.Root.CancelReason)
	if err != nil {
		return nil, nil, ErrFanoutCancelFinalizationRequest
	}
	args := make([]any, 0, 25)
	for _, value := range request.arguments {
		args = append(args, value)
	}
	args = append(args, protection...)
	args = append(args, strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10), strconv.Itoa(MaxFanoutCancelFinalizationBytes), string(body), request.intentDigest, strconv.FormatInt(s.description.Config.CompletionMaxLen, 10))
	return append([]string(nil), request.keys...), args, nil
}

// parseFanoutCancelFinalizationReply 业务作用：整体核对最终根状态、原完成事件及固定保留期限，裸终态或矛盾回执不能成为本次完成依据。
// 参数说明：
// - raw：一次真实最终脚本的完整回复，不调用任意对象方法。
// - proof：本次原全量证明，限定总数、原Action修订和时间下界。
// - config：本次原完整配置，限定保留期限且采用不得重计时。
// 返回：完整最终确认或单项确定拒绝；未知、畸形、精度、因果或期限不成立整体Unknown，无部分结果。
func parseFanoutCancelFinalizationReply(raw any, proof FanoutCancelBatchDescription, config RuntimeConfig) (*FanoutCancelFinalizationResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 8 {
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
		return &FanoutCancelFinalizationResult{description: &FanoutCancelFinalizationResultDescription{Code: code}}, ErrFanoutCancelFinalizationRejected
	}
	if len(fields) != 8 {
		return nil, ErrFanoutCancelFinalizationUnknown
	}
	state, ok := fields[1].(string)
	if !ok || state != "CANCELLED" {
		return nil, ErrFanoutCancelFinalizationUnknown
	}
	event, ok := fields[6].(string)
	if !ok || !manualFireStreamID(event) {
		return nil, ErrFanoutCancelFinalizationUnknown
	}
	var values [8]int64
	for _, index := range []int{2, 3, 4, 5, 7} {
		text, ok := fields[index].(string)
		if !ok || text == "" {
			return nil, ErrFanoutCancelFinalizationUnknown
		}
		values[index], err = runRecordInteger(text)
		if err != nil {
			return nil, ErrFanoutCancelFinalizationUnknown
		}
	}
	if values[2] != int64(proof.Root.ShardTotal) || values[3] != proof.Action.Revision || values[4] < proof.RedisNow || values[4] < proof.ProtectedAt || values[4] < proof.Action.CompletedAt || values[7] < values[4] || config.FanoutRetentionMillis > MaxPersistentInteger-values[4] || values[5] != values[4]+config.FanoutRetentionMillis {
		return nil, ErrFanoutCancelFinalizationUnknown
	}
	return &FanoutCancelFinalizationResult{description: &FanoutCancelFinalizationResultDescription{
		Code:           code,
		State:          FanoutRootCancelled,
		ShardTotal:     int32(values[2]),
		ActionRevision: values[3],
		FinishedAt:     values[4],
		ExpireAt:       values[5],
		CompletionID:   event,
		RedisNow:       values[7],
	}}, nil
}
