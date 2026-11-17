package job

import (
	"context"
	_ "embed"
	"strconv"
	"time"
)

//go:embed lua/verify_absent_fanout_creation_cancel.lua
var verifyAbsentFanoutCreationCancelScript string

//go:embed lua/cancel_absent_fanout_creation.lua
var cancelAbsentFanoutCreationScript string

// CancelAbsentFanoutCreation 业务作用：从原创建等待权威建立整桶缺席取消屏障，防止未确认的迟到创建重新开放本批次。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原总预算，覆盖两阶段I/O、完整解释、defer及最终日志。
// - request：同私有来源及完整配置的原缺席取消请求，保留真实Prepare、原Begin选择及全部成员坐标。
// 返回：完整CANCELLING屏障或同原意图的零写采用；原普通根拒绝及只读异常不发送屏障，屏障已发异常沿共同取消Unknown先保护Node。成功不生成分片终态、完成事件或GC，不完成普通根或清除旧未知。
func (p *RuntimeProfile) CancelAbsentFanoutCreation(ctx context.Context, request *FanoutAbsentCreationCancelRequest) (result *FanoutAbsentCreationCancelResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil {
		return nil, ErrFanoutAbsentCreationCancelRequest
	}
	r := request.state
	b := r.beginning
	if b.prepared.declaration.keyspace != s.layout.keyspace || r.config != s.description.Config ||
		b.config != s.description.Config || b.prepared.config != s.description.Config ||
		b.prepared.declaration.config != s.description.Config {
		return nil, ErrFanoutAbsentCreationCancelRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		s.observeFanoutAbsentCreationCancel(nil, err)
		return nil, err
	}
	if err := (&RuntimeProfile{state: s}).Confirm(ctx); err != nil {
		s.observeFanoutAbsentCreationCancel(nil, err)
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		s.observeFanoutAbsentCreationCancel(nil, err)
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutAbsentCreationCancel(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutCancelVerification
			if sent {
				err = ErrFanoutCancelUnknown
			}
		}
		if sent {
			// 屏障可能已关闭创建但watch或完整确认尚未知，必须先保留共同未决并停止Node准入，再进入诊断。
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeFanoutAbsentCreationCancel(result, err)
	}()
	s.recoverFanoutAbsentCreationCancelCapacity()
	keys, args, planErr := s.fanoutRootPreparePlan(b.prepared)
	if planErr != nil {
		completed = true
		return nil, ErrFanoutAbsentCreationCancelRequest
	}
	args = append(args, strconv.FormatInt(b.description.PreparedDeadlineAt, 10))
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	deadline, _ := ctx.Deadline()
	window := int64((time.Until(deadline) + time.Millisecond - 1) / time.Millisecond)
	// 当前普通根仍须保持原token、创建等待及完整准备退出，历史Prepare不能覆盖后续完成或部分等待转换。
	raw, readErr := s.layout.source.client.Eval(ctx, verifyAbsentFanoutCreationCancelScript, keys, args...).Result()
	if readErr != nil || layoutCallContext(ctx) != nil {
		completed = true
		if ctx.Err() != nil {
			return nil, ErrLayoutContext
		}
		return nil, ErrFanoutCancelVerification
	}
	proofNow, rejected, proofErr := parseAbsentFanoutCreationCancelProof(raw, b.description.PreparedDeadlineAt)
	if proofErr != nil {
		completed = true
		return rejected, proofErr
	}
	arguments := make([]any, 0, 26)
	for _, value := range r.description.Arguments {
		arguments = append(arguments, value)
	}
	arguments = append(arguments,
		strconv.FormatInt(proofNow, 10),
		strconv.FormatInt(window, 10),
		strconv.FormatInt(r.config.ClockDriftAllowanceMillis, 10),
		strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10),
	)
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 桶内同次核对全部原成员和控制索引后先关闭创建，取消不允许撤销仍在实际执行的发送责任。
	sent = true
	raw, commandErr := s.layout.source.client.Eval(ctx, cancelAbsentFanoutCreationScript, r.description.Keys, arguments...).Result()
	if commandErr != nil {
		result, err = nil, ErrFanoutCancelUnknown
	} else {
		result, err = parseAbsentFanoutCreationCancelReply(raw, r, proofNow, window)
		if err == nil {
			result.confirmed = r
		}
	}
	completed = true
	return result, err
}

// parseAbsentFanoutCreationCancelProof 业务作用：完整解释原普通根的只读取消依据，不将根拒绝转成屏障发送许可。
// 参数说明：
// - raw：单次完整响应，不调用动态对象方法。
// - deadline：原真实Prepare保存的固定创建截止，允许该时刻已经届满。
// 返回：规范当前时刻，或带原普通根拒绝码的确定拒绝；畸形响应整体verification失败，不生成持久Unknown。
func parseAbsentFanoutCreationCancelProof(raw any, deadline int64) (int64, *FanoutAbsentCreationCancelResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return 0, nil, ErrFanoutCancelVerification
	}
	if len(fields) == 1 {
		name, valid := fields[0].(string)
		if valid {
			if code, parseErr := ParseFanoutRootPrepareCode(name); parseErr == nil && code >= FanoutRootPrepareStateMismatch {
				return 0, &FanoutAbsentCreationCancelResult{description: &FanoutAbsentCreationCancelResultDescription{
					Code:            FanoutCancelStateMismatch,
					RootRefusalCode: code,
				}}, ErrFanoutCancelRejected
			}
		}
		return 0, nil, ErrFanoutCancelVerification
	}
	if len(fields) != 3 || fields[0] != "OK" || fields[2] != strconv.FormatInt(deadline, 10) {
		return 0, nil, ErrFanoutCancelVerification
	}
	text, ok := fields[1].(string)
	if !ok {
		return 0, nil, ErrFanoutCancelVerification
	}
	now, err := runRecordInteger(text)
	if err != nil || now <= 0 {
		return 0, nil, ErrFanoutCancelVerification
	}
	return now, nil, nil
}

// parseAbsentFanoutCreationCancelReply 业务作用：整体解释缺席取消屏障的完整确认，不凭部分回执交付持久保护权威。
// 参数说明：
// - raw：一次真实屏障发送的完整响应。
// - request：原私有屏障请求，限定全量成员及完整配置。
// - proofNow：本次原普通根实际复验时刻。
// - window：原上下文在证明开始时的剩余毫秒预算，不得重新取得。
// 返回：完整保护或严格采用，确定拒绝只有Code；状态、计数、时刻、预算或协议矛盾整体共同取消Unknown。
func parseAbsentFanoutCreationCancelReply(raw any, request *fanoutAbsentCreationCancelRequestState, proofNow, window int64) (*FanoutAbsentCreationCancelResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return nil, ErrFanoutCancelUnknown
	}
	name, ok := fields[0].(string)
	if !ok || len(name) > 32 {
		return nil, ErrFanoutCancelUnknown
	}
	code, err := ParseFanoutCancelCode(name)
	if err != nil || code == FanoutCancelAlreadyCompleted || code == FanoutCancelNotFound {
		return nil, ErrFanoutCancelUnknown
	}
	if code != FanoutCancelOK && code != FanoutCancelAdopted {
		if len(fields) != 1 {
			return nil, ErrFanoutCancelUnknown
		}
		return &FanoutAbsentCreationCancelResult{description: &FanoutAbsentCreationCancelResultDescription{Code: code}}, ErrFanoutCancelRejected
	}
	if len(fields) != 6 || fields[1] != "CANCELLING" || fields[2] != request.beginning.description.Arguments[9] {
		return nil, ErrFanoutCancelUnknown
	}
	var values [3]int64
	for index := range values {
		text, valid := fields[index+3].(string)
		if !valid {
			return nil, ErrFanoutCancelUnknown
		}
		values[index], err = runRecordInteger(text)
		if err != nil {
			return nil, ErrFanoutCancelUnknown
		}
	}
	protected, next, now := values[0], values[1], values[2]
	drift := request.config.ClockDriftAllowanceMillis
	if protected <= 0 || next != protected || now < protected || code == FanoutCancelOK && protected != now ||
		proofNow > now && proofNow-now > drift || now > proofNow && now-proofNow > drift+window {
		return nil, ErrFanoutCancelUnknown
	}
	return &FanoutAbsentCreationCancelResult{description: &FanoutAbsentCreationCancelResultDescription{
		Code:           code,
		State:          FanoutRootCancelling,
		ShardTotal:     request.beginning.description.ShardTotal,
		ObservedAbsent: request.beginning.description.ShardTotal,
		ProtectedAt:    protected,
		NextWatchAt:    next,
		RedisNow:       now,
	}}, nil
}
