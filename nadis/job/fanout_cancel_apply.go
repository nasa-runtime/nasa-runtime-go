package job

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"strconv"
)

const MaxFanoutCancelApplyBytes = 32 * 1024 * 1024

var (
	ErrFanoutCancelApplyRequest  = errors.New("nadis/job: fanout cancellation action request rejected")
	ErrFanoutCancelApplyRejected = errors.New("nadis/job: fanout cancellation action refused")
	ErrFanoutCancelApplyUnknown  = errors.New("nadis/job: fanout cancellation action outcome unknown")
)

//go:embed lua/cancel_fanout_batch.lua
var cancelFanoutBatchScript string

// CancelFanoutBatch 业务作用：沿原冻结动作修订取消完整现有分片，运行中业务只接收协作信号，不以取消请求代替真实退出。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的预算，来源额度覆盖真实发送、完整解释、defer和最终日志。
// - request：本profile同私有Keyspace及完整参数的原冻结批次请求，不自动换游标、目标或请求摘要。
// 返回：完整动作、满足严格后置的显式历史采用或确定拒绝；已发送后异常整体Unknown并先保护Node，不重发或补半写。根保持CANCELLING，不发布最终事件或GC、不完成普通根。
func (p *RuntimeProfile) CancelFanoutBatch(ctx context.Context, request *FanoutCancelBatchRequest) (result *FanoutCancelApplyResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || request.state.batch == nil {
		return nil, ErrFanoutCancelApplyRequest
	}
	r := request.state
	if r.batch.keyspace != s.layout.keyspace || r.batch.config != s.description.Config {
		return nil, ErrFanoutCancelApplyRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		s.observeFanoutCancelApply(nil, err)
		return nil, err
	}
	if err := (&RuntimeProfile{state: s}).Confirm(ctx); err != nil {
		s.observeFanoutCancelApply(nil, err)
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		s.observeFanoutCancelApply(nil, err)
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutCancelApply(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutCancelApplyRequest
			if sent {
				err = ErrFanoutCancelApplyUnknown
			}
		}
		if sent {
			// 分片可能已经取消而根动作尚未完整发布，先保存独立未决并关闭准入，再进入可能阻塞的诊断。
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeFanoutCancelApply(result, err)
	}()
	s.recoverFanoutCancelApplyCapacity()
	keys, args, planErr := s.fanoutCancelApplyPlan(r)
	if planErr != nil {
		completed = true
		return nil, ErrFanoutCancelApplyRequest
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 原观察不授予当前权威，脚本必须在任何副作用前复验当前修订、完整保护及全部逐片控制。
	sent = true
	raw, commandErr := s.layout.source.client.Eval(ctx, cancelFanoutBatchScript, keys, args...).Result()
	if commandErr != nil {
		result, err = nil, ErrFanoutCancelApplyUnknown
	} else {
		result, err = parseFanoutCancelApplyReply(raw, r.batch.description, r.batch.config)
	}
	completed = true
	return result, err
}

// fanoutCancelApplyPlan 业务作用：保留两端共同取消键参数并追加原完整保护及冻结控制材料，避免发送时重新选择目标。
// 参数说明：
// - request：本来源原不可变观察及完整动作摘要。
// 返回：独立有序键和28参数；有界JSON或保护派生不成立拒绝，不读取或改变持久数据。
func (s *runtimeProfileState) fanoutCancelApplyPlan(request *fanoutCancelBatchRequestState) ([]string, []any, error) {
	v := request.batch.description
	body, err := json.Marshal(v)
	if err != nil || len(body) > MaxFanoutCancelApplyBytes {
		return nil, nil, ErrFanoutCancelApplyRequest
	}
	_, protection, err := s.fanoutCancelPlan(v.Root, v.Root.CancelReason)
	if err != nil {
		return nil, nil, ErrFanoutCancelApplyRequest
	}
	args := make([]any, 0, 28)
	for _, value := range v.Arguments {
		args = append(args, value)
	}
	args = append(args, protection...)
	args = append(args, strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10), strconv.Itoa(MaxFanoutCancelApplyBytes), string(body), request.intentDigest)
	return append([]string(nil), v.Keys...), args, nil
}

// parseFanoutCancelApplyReply 业务作用：整体解释本次精确修订及有界取消进度，半回执或矛盾时间不能成为动作已完成的依据。
// 参数说明：
// - raw：一次真实动作脚本的完整响应，不调用任意对象方法。
// - batch：本次原观察，限定动作修订、范围和原时刻。
// - config：本次原完整参数，限定末批再扫描间隔。
// 返回：完整确认或单项确定拒绝；不完整、未知、越界或因果关系错误整体Unknown，不交付前缀。
func parseFanoutCancelApplyReply(raw any, batch FanoutCancelBatchDescription, config RuntimeConfig) (*FanoutCancelApplyResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 10 {
		return nil, ErrFanoutCancelApplyUnknown
	}
	name, ok := fields[0].(string)
	if !ok || len(name) > 32 {
		return nil, ErrFanoutCancelApplyUnknown
	}
	code, err := ParseFanoutCancelApplyCode(name)
	if err != nil {
		return nil, ErrFanoutCancelApplyUnknown
	}
	if code != FanoutCancelApplyOK && code != FanoutCancelApplyAdopted {
		if len(fields) != 1 {
			return nil, ErrFanoutCancelApplyUnknown
		}
		return &FanoutCancelApplyResult{description: &FanoutCancelApplyResultDescription{Code: code}}, ErrFanoutCancelApplyRejected
	}
	if len(fields) != 10 {
		return nil, ErrFanoutCancelApplyUnknown
	}
	var values [10]int64
	for index := 1; index < len(fields); index++ {
		text, ok := fields[index].(string)
		if !ok || text == "" {
			return nil, ErrFanoutCancelApplyUnknown
		}
		values[index], err = runRecordInteger(text)
		if err != nil {
			return nil, ErrFanoutCancelApplyUnknown
		}
	}
	next := batch.Start + batch.Count
	if next == batch.Root.ShardTotal {
		next = 0
	}
	var cancelled, signalled int64
	for _, row := range batch.Shards {
		if !row.Exists {
			return nil, ErrFanoutCancelApplyUnknown
		}
		switch row.State {
		case StateRunning:
			signalled++
		case StateAwaitingReceipt, StateReceived, StateRetryWait, StateAwaitingCapability:
			cancelled++
		case StateSucceeded, StateFailed, StateDead, StateSkipped, StateCancelled:
		default:
			return nil, ErrFanoutCancelApplyUnknown
		}
	}
	if values[1] != batch.Action.Revision+1 || values[2] != int64(batch.Start) || values[3] != int64(batch.Count) || values[4] != int64(next) || values[5] < batch.RedisNow || values[5] < batch.ProtectedAt || values[9] < values[5] || values[7] != cancelled || values[8] != signalled {
		return nil, ErrFanoutCancelApplyUnknown
	}
	watch := values[5]
	if next == 0 {
		if config.MinScanIntervalMillis > MaxPersistentInteger-watch {
			return nil, ErrFanoutCancelApplyUnknown
		}
		watch += config.MinScanIntervalMillis
	}
	if values[6] != watch {
		return nil, ErrFanoutCancelApplyUnknown
	}
	return &FanoutCancelApplyResult{description: &FanoutCancelApplyResultDescription{
		Code:        code,
		Revision:    values[1],
		Start:       int32(values[2]),
		Count:       int32(values[3]),
		NextCursor:  int32(values[4]),
		AppliedAt:   values[5],
		NextWatchAt: values[6],
		Cancelled:   int32(values[7]),
		Signalled:   int32(values[8]),
		RedisNow:    values[9],
	}}, nil
}
