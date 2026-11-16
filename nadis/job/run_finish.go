package job

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
)

//go:embed lua/finish_run.lua
var finishRunScript string

var (
	ErrRunFinishRejected = errors.New("nadis/job: run completion refused")
	ErrRunFinishUnknown  = errors.New("nadis/job: run completion outcome unknown")
)

// FinishRun 业务作用：在原普通attempt仍持有效执行权时提交一次持久结果，按共享状态机推进重试、终态、固定延迟与有界串行交接。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总调用；源额度覆盖真实命令、完整解释与终态日志。
// - request：本profile原来源和完整运行配置的冻结普通完成请求，不能由描述重建或用于Fanout。
// 返回：完整已知回执；门禁拒绝带回执及ErrRunFinishRejected，命令异常或畸形回复为Unknown且可能已经部分提交。不自动重发、不证明Handler或其子任务真实退出，不隐式投递唤醒消息。
func (p *RuntimeProfile) FinishRun(ctx context.Context, request *RunFinishRequest) (result *RunFinishResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || request.state.declaration.keyspace != s.layout.keyspace || request.state.config != s.description.Config {
		return nil, ErrRunFinishRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	// 同一布局及完整运行参数先获得确认，不允许完成结果越过另一持久合同的未知或拒绝。
	if err := p.Confirm(ctx); err != nil {
		s.observeRunFinish(nil, err)
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeRunFinish(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	// 只有命令、解释、defer和日志实际退出才归还额度，取消不能抹去可能已经写入的完成事实。
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrRunFinishUnknown
		}
		// 完成可能已推进重试或串行队首，先保留节点未决责任，避免日志期间继续新业务。
		protectOrdinaryUnknown(ctx, err)
		s.observeRunFinish(result, err)
	}()
	if decision := s.runFinishBusy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob run completion capacity recovered",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "run_finish",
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
		return nil, ErrRunFinishRequest
	}
	keys := append(view.Keys[:], indexes.Fences)
	args := make([]any, 0, 22)
	for _, value := range view.Arguments {
		args = append(args, value)
	}
	definition := request.state.declaration.definition.description
	concurrency, _ := definition.Concurrency.WireName()
	args = append(args,
		view.WorkerName,
		view.Qualifier,
		strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10),
		strconv.FormatInt(definition.DefinitionRevision, 10),
		strconv.FormatInt(definition.ContractRevision, 10),
		definition.SchemaID,
		definition.WireCodecs,
		concurrency,
	)
	raw, commandErr := s.layout.source.client.Eval(ctx, finishRunScript, keys, args...).Result()
	if commandErr != nil {
		result, err = nil, ErrRunFinishUnknown
	} else {
		result, err = parseRunFinishReply(raw, view.RetryDelayMillis)
	}
	completed = true
	return result, err
}

// parseRunFinishReply 业务作用：整体验证普通完成的状态、服务端时刻及唤醒延迟，不把畸形或部分完成回复当成持久成功。
// 参数说明：
// - raw：一次命令的固定数组回复，仅接纳有界文本。
// - retryDelay：冻结请求的实际重试延迟，限定RETRY_WAIT唯一可交付的正唤醒延迟。
// 返回：单字段已知拒绝，或完整四字段OK；成功状态及唤醒关系不一致、未知、额外或非法字段整体Unknown。
func parseRunFinishReply(raw any, retryDelay int64) (*RunFinishResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 4 {
		return nil, ErrRunFinishUnknown
	}
	name, ok := fields[0].(string)
	if !ok || len(name) > 32 {
		return nil, ErrRunFinishUnknown
	}
	code, err := ParseRunFinishCode(name)
	if err != nil {
		return nil, ErrRunFinishUnknown
	}
	if code != RunFinishOK {
		if len(fields) != 1 {
			return nil, ErrRunFinishUnknown
		}
		return &RunFinishResult{description: &RunFinishResultDescription{Code: code}}, ErrRunFinishRejected
	}
	if len(fields) != 4 {
		return nil, ErrRunFinishUnknown
	}
	stateText, ok := fields[1].(string)
	if !ok || len(stateText) > 32 {
		return nil, ErrRunFinishUnknown
	}
	state, err := ParseState(stateText)
	if err != nil || state != StateSucceeded && state != StateFailed && state != StateDead && state != StateCancelled && state != StateRetryWait {
		return nil, ErrRunFinishUnknown
	}
	nowText, ok := fields[2].(string)
	if !ok || len(nowText) > 16 {
		return nil, ErrRunFinishUnknown
	}
	now, err := runRecordInteger(nowText)
	if err != nil || now <= 0 {
		return nil, ErrRunFinishUnknown
	}
	delayText, ok := fields[3].(string)
	if !ok || len(delayText) == 0 || len(delayText) > 16 {
		return nil, ErrRunFinishUnknown
	}
	delay := int64(-1)
	if delayText != "-1" {
		delay, err = runRecordInteger(delayText)
		if err != nil || delay > MaxPersistentInteger-now {
			return nil, ErrRunFinishUnknown
		}
	}
	// 串行交接可把任何成功结局的唤醒收敛为零；正延迟只能对应本请求的重试，终态只可无唤醒或立即交接。
	if state == StateRetryWait {
		if retryDelay <= 0 || delay != 0 && delay != retryDelay {
			return nil, ErrRunFinishUnknown
		}
	} else if delay != -1 && delay != 0 {
		return nil, ErrRunFinishUnknown
	}
	return &RunFinishResult{description: &RunFinishResultDescription{
		Code:            code,
		State:           state,
		RedisNow:        now,
		WakeDelayMillis: delay,
	}}, nil
}
