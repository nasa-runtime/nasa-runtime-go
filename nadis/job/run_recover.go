package job

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
)

//go:embed lua/recover_run.lua
var recoverRunScript string

var (
	ErrRunRecoverRejected = errors.New("nadis/job: run recovery not applied")
	ErrRunRecoverUnknown  = errors.New("nadis/job: run recovery outcome unknown")
)

// RecoverRun 业务作用：在当前冻结恢复策略及服务端双份到期租约内撤销普通Run旧owner，推进共享重试、终态与有限串行交接。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总调用，额度保留到真实命令、解释与终态日志。
// - request：原私有来源及完整运行配置的普通冻结恢复意图，不要求持有旧owner或token。
// 返回：完整回执；STALE、NOT_DUE和保护拒绝带回执及ErrRunRecoverRejected，异常或畸形回复为Unknown且可能已部分撤权。不自动重发、不停止旧Handler、不启动新执行或隐式唤醒。
func (p *RuntimeProfile) RecoverRun(ctx context.Context, request *RunRecoverRequest) (result *RunRecoverResult, err error) {
	return p.recoverObservedRun(ctx, request, nil)
}

// recoverObservedRun 业务作用：同步提交原恢复意图，在最终日志之前通知受管owner完整或未知结局，使保护不依赖输出进度。
// 参数说明：
// - ctx：原单次总预算，来源额度覆盖真实命令和全部观测。
// - request：原冻结恢复材料，不替换目标、策略或来源。
// - observe：可选内部同步观察，只发布短控制状态，不执行I/O或输出日志。
// 返回：与公开恢复入口相同的完整回执或固定失败；观察不解除来源责任、不自动重发或开放新执行。
func (p *RuntimeProfile) recoverObservedRun(ctx context.Context, request *RunRecoverRequest, observe func(*RunRecoverResult, error)) (result *RunRecoverResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || request.state.declaration.keyspace != s.layout.keyspace || request.state.config != s.description.Config {
		return nil, ErrRunRecoverRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	// 共同布局与完整运行参数先确认，恢复不能越过来源合同拒绝或未知的发布事实。
	if err := p.Confirm(ctx); err != nil {
		s.observeRunRecover(nil, err)
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeRunRecover(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	// 恢复可能已经撤旧owner，等待取消不能提前释放真实命令及日志责任或把它改成未执行。
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrRunRecoverUnknown
		}
		if observe != nil {
			observe(result, err)
		}
		s.observeRunRecover(result, err)
	}()
	if decision := s.runRecoverBusy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob run recovery capacity recovered",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "run_recover",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	if err := layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	view := request.state.description
	keyspace := &Keyspace{state: request.state.declaration.keyspace}
	indexes, keyErr := keyspace.Shard(view.Shard)
	if keyErr != nil {
		completed = true
		return nil, ErrRunRecoverRequest
	}
	keys := append(view.Keys[:], indexes.Fences)
	args := make([]any, 0, 19)
	for _, value := range view.Arguments {
		args = append(args, value)
	}
	definition := request.state.declaration.definition.description
	schedule, _ := definition.ScheduleType.WireName()
	trigger, _ := definition.Trigger.WireName()
	args = append(args,
		view.Qualifier,
		strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10),
		strconv.FormatInt(definition.DefinitionRevision, 10),
		definition.DefinitionDigest,
		strconv.FormatInt(definition.RetryDelayMillis, 10),
		schedule,
		strconv.FormatInt(definition.IntervalMillis, 10),
		strconv.FormatUint(uint64(view.Shard), 10),
		trigger,
	)
	raw, commandErr := s.layout.source.client.Eval(ctx, recoverRunScript, keys, args...).Result()
	if commandErr != nil {
		result, err = nil, ErrRunRecoverUnknown
	} else {
		result, err = parseRunRecoverReply(raw, view.RetryDelayMillis)
	}
	completed = true
	return result, err
}

// parseRunRecoverReply 业务作用：整体核对普通恢复的过期裁决、状态和唤醒事实，不把零值或缺失字段当成新执行权。
// 参数说明：
// - raw：一次真实命令的固定数组回复。
// - retryDelay：原请求冻结的实际重试延迟。
// 返回：完整STALE、NOT_DUE截止或保护拒绝，或严格四字段OK；未知、类型、字段数量、整数及状态关系错误整体Unknown。
func parseRunRecoverReply(raw any, retryDelay int64) (*RunRecoverResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 4 {
		return nil, ErrRunRecoverUnknown
	}
	name, ok := fields[0].(string)
	if !ok || len(name) > 32 {
		return nil, ErrRunRecoverUnknown
	}
	code, err := ParseRunRecoverCode(name)
	if err != nil {
		return nil, ErrRunRecoverUnknown
	}
	if code == RunRecoverNotDue {
		if len(fields) != 2 {
			return nil, ErrRunRecoverUnknown
		}
		text, ok := fields[1].(string)
		if !ok || len(text) == 0 || len(text) > 16 {
			return nil, ErrRunRecoverUnknown
		}
		lease, err := runRecordInteger(text)
		if err != nil || lease <= 0 {
			return nil, ErrRunRecoverUnknown
		}
		return &RunRecoverResult{description: &RunRecoverResultDescription{
			Code:       code,
			LeaseUntil: lease,
		}}, ErrRunRecoverRejected
	}
	if code != RunRecoverOK {
		if len(fields) != 1 {
			return nil, ErrRunRecoverUnknown
		}
		return &RunRecoverResult{description: &RunRecoverResultDescription{Code: code}}, ErrRunRecoverRejected
	}
	if len(fields) != 4 {
		return nil, ErrRunRecoverUnknown
	}
	stateText, ok := fields[1].(string)
	if !ok || len(stateText) > 32 {
		return nil, ErrRunRecoverUnknown
	}
	state, err := ParseState(stateText)
	if err != nil || state != StateRetryWait && state != StateDead && state != StateCancelled {
		return nil, ErrRunRecoverUnknown
	}
	nowText, ok := fields[2].(string)
	if !ok || len(nowText) > 16 {
		return nil, ErrRunRecoverUnknown
	}
	now, err := runRecordInteger(nowText)
	if err != nil || now <= 0 {
		return nil, ErrRunRecoverUnknown
	}
	delayText, ok := fields[3].(string)
	if !ok || len(delayText) == 0 || len(delayText) > 16 {
		return nil, ErrRunRecoverUnknown
	}
	delay := int64(-1)
	if delayText != "-1" {
		delay, err = runRecordInteger(delayText)
		if err != nil || delay > MaxPersistentInteger-now {
			return nil, ErrRunRecoverUnknown
		}
	}
	if state == StateRetryWait {
		if retryDelay <= 0 || delay != 0 && delay != retryDelay {
			return nil, ErrRunRecoverUnknown
		}
	} else if delay != -1 && delay != 0 {
		return nil, ErrRunRecoverUnknown
	}
	return &RunRecoverResult{description: &RunRecoverResultDescription{
		Code:            code,
		State:           state,
		RedisNow:        now,
		WakeDelayMillis: delay,
	}}, nil
}
