package job

import (
	"context"
	_ "embed"
	"strconv"
)

//go:embed lua/finalize_absent_fanout_creation_cancel.lua
var finalizeAbsentFanoutCreationCancelScript string

// FinalizeFanoutAbsentCreationCancel 业务作用：在同槽复验原完整缺席屏障及真实历史，先发布完成事件和GC、最后收敛独立取消桶。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原总预算，覆盖真实I/O、完整解释、defer和最终日志。
// - request：同私有来源及完整配置的原独立最终请求，保存原Prepare、Begin、全量屏障及真实确认。
// 返回：完整独立CANCELLED或同原意图严格采用；缺席根不重建，部分发布不补，已发异常沿共同最终发布Unknown先保护Node。不完成普通根、标记对账、清除旧未知或证明旧业务已经退出。
func (p *RuntimeProfile) FinalizeFanoutAbsentCreationCancel(ctx context.Context, request *FanoutAbsentCreationCancelFinalizationRequest) (result *FanoutAbsentCreationCancelFinalizationResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil {
		return nil, ErrFanoutAbsentCreationCancelFinalizationRequest
	}
	r := request.state
	if r.barrier.beginning.prepared.declaration.keyspace != s.layout.keyspace ||
		r.config != s.description.Config || r.barrier.config != s.description.Config ||
		r.barrier.beginning.config != s.description.Config {
		return nil, ErrFanoutAbsentCreationCancelFinalizationRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		s.observeFanoutAbsentCreationCancelFinalize(nil, err)
		return nil, err
	}
	if err := (&RuntimeProfile{state: s}).Confirm(ctx); err != nil {
		s.observeFanoutAbsentCreationCancelFinalize(nil, err)
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		s.observeFanoutAbsentCreationCancelFinalize(nil, err)
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutAbsentCreationCancelFinalize(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutAbsentCreationCancelFinalizationRequest
			if sent {
				err = ErrFanoutCancelFinalizationUnknown
			}
		}
		if sent {
			// 完成事件或GC可能已经发布，先保留独立未决并关闭共同准入，再进入可能阻塞的最终诊断。
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeFanoutAbsentCreationCancelFinalize(result, err)
	}()
	s.recoverFanoutAbsentCreationCancelFinalizeCapacity()
	keys, args, planErr := s.fanoutAbsentCreationCancelFinalizationPlan(r)
	if planErr != nil {
		completed = true
		return nil, planErr
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 当前完整屏障与全部成员仍须同次复验，原确认只限定历史，不能跳过实际控制门禁或重建缺失根。
	sent = true
	raw, commandErr := s.layout.source.client.Eval(ctx, finalizeAbsentFanoutCreationCancelScript, keys, args...).Result()
	if commandErr != nil {
		result, err = nil, ErrFanoutCancelFinalizationUnknown
	} else {
		result, err = parseAbsentFanoutCreationCancelFinalizationReply(raw, r)
		if err == nil {
			result.confirmed = r
		}
	}
	completed = true
	return result, err
}

// fanoutAbsentCreationCancelFinalizationPlan 业务作用：从原独立请求生成完整同槽最终参数，不丢弃原屏障或真实观察历史。
// 参数说明：
// - request：入口已校验来源及配置的原私有最终请求。
// 返回：7+N键和28参数；成员范围不符拒绝。纯内存，不读取时钟、重新计时或修改持久记录。
func (s *runtimeProfileState) fanoutAbsentCreationCancelFinalizationPlan(request *fanoutAbsentCreationCancelFinalizationRequestState) ([]string, []any, error) {
	v := request.description
	total := int(request.barrier.beginning.description.ShardTotal)
	if total < 1 || total > MaxSnapshotMembers || len(v.Keys) != 7+total || len(v.Original.Keys) != 6+total {
		return nil, nil, ErrFanoutAbsentCreationCancelFinalizationRequest
	}
	args := make([]any, 0, 28)
	for _, value := range v.Original.Arguments {
		args = append(args, value)
	}
	args = append(args,
		v.IntentDigest,
		v.Arguments[2],
		strconv.FormatInt(v.Confirmation.ProtectedAt, 10),
		strconv.FormatInt(v.Confirmation.RedisNow, 10),
		strconv.FormatInt(request.config.CompletionMaxLen, 10),
		strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10),
	)
	return append([]string(nil), v.Keys...), args, nil
}

// parseAbsentFanoutCreationCancelFinalizationReply 业务作用：整体解释独立缺席取消最终确认，不将前缀或物理取消标量伪装为完整结果。
// 参数说明：
// - raw：单次真实最终发布的完整响应，不调用动态对象方法。
// - request：原私有最终请求，限定总数、原保护时刻、观察下界及完整保留期。
// 返回：完整独立结果或仅Code的确定拒绝；未知、畸形、分类、时刻或期限矛盾整体共同最终发布Unknown。
func parseAbsentFanoutCreationCancelFinalizationReply(raw any, request *fanoutAbsentCreationCancelFinalizationRequestState) (*FanoutAbsentCreationCancelFinalizationResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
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
		return &FanoutAbsentCreationCancelFinalizationResult{description: &FanoutAbsentCreationCancelFinalizationResultDescription{Code: code}}, ErrFanoutCancelFinalizationRejected
	}
	if len(fields) != 9 || fields[1] != "CANCELLED" ||
		fields[2] != request.barrier.beginning.description.Arguments[9] || fields[3] != fields[2] {
		return nil, ErrFanoutCancelFinalizationUnknown
	}
	event, valid := fields[7].(string)
	if !valid || !manualFireStreamID(event) {
		return nil, ErrFanoutCancelFinalizationUnknown
	}
	var values [9]int64
	for _, index := range []int{4, 5, 6, 8} {
		text, valid := fields[index].(string)
		if !valid {
			return nil, ErrFanoutCancelFinalizationUnknown
		}
		values[index], err = runRecordInteger(text)
		if err != nil {
			return nil, ErrFanoutCancelFinalizationUnknown
		}
	}
	ack, retention := request.description.Confirmation, request.config.FanoutRetentionMillis
	if values[4] != ack.ProtectedAt || values[5] < ack.RedisNow || values[8] < values[5] ||
		retention > MaxPersistentInteger-values[5] || values[6] != values[5]+retention ||
		code == FanoutCancelFinalizationOK && values[5] != values[8] {
		return nil, ErrFanoutCancelFinalizationUnknown
	}
	total := request.barrier.beginning.description.ShardTotal
	return &FanoutAbsentCreationCancelFinalizationResult{description: &FanoutAbsentCreationCancelFinalizationResultDescription{
		Code:             code,
		State:            FanoutRootCancelled,
		ShardTotal:       total,
		AbsentRegistered: total,
		ProtectedAt:      values[4],
		FinishedAt:       values[5],
		ExpireAt:         values[6],
		CompletionID:     event,
		RedisNow:         values[8],
	}}, nil
}
