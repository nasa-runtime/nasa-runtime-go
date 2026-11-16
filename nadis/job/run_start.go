package job

import (
	"context"
	_ "embed"
	"errors"
	"math"
)

var (
	ErrRunStartRejected = errors.New("nadis/job: run start refused")
	ErrRunStartUnknown  = errors.New("nadis/job: run start outcome unknown")
)

//go:embed lua/start_parallel_run.lua
var startParallelRunScript string

// StartParallelRun 业务作用：在冻结来源和运行参数内执行一次普通并行Run持久领取，保留attempt、单调token、租约及消息处理的真实回执。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总调用；来源额度保留到真实命令、解释和终态日志退出。
// - request：本profile原私有来源及完整运行参数的冻结普通领取请求，定义须为PARALLEL。
// 返回：完整持久回执；已知不领取带回执及ErrRunStartRejected，失败或畸形回执为nil及Unknown，可能已写入部分事实。完整ACK不因随后取消丢失；不自动重发、不执行Handler、不建立本地租约监督或授予并发业务槽。
func (p *RuntimeProfile) StartParallelRun(ctx context.Context, request *RunStartRequest) (result *RunStartResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || request.state.declaration.keyspace != s.layout.keyspace || request.state.config != s.description.Config || request.state.declaration.definition.description.Concurrency != ConcurrencyParallel {
		return nil, ErrRunStartRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	// 共同布局和运行参数须先确认；固定命令不能越过另一份合同的拒绝或未知结局。
	if err := p.Confirm(ctx); err != nil {
		s.observeParallelRunStart(nil, err)
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeParallelRunStart(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	// 取消只终止等待意图，不能把仍可能更新fence或ACK的真实调用当成资源已退出。
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrRunStartUnknown
		}
		// 领取可能已改变owner或fence，节点共同保护必须先于任何未知诊断生效。
		protectOrdinaryUnknown(ctx, err)
		s.observeParallelRunStart(result, err)
	}()
	if decision := s.parallelStartBusy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob parallel run claim capacity recovered",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "parallel_run_start",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	if err := layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	view := request.state.description
	args := make([]any, 0, len(view.Arguments)+1)
	for _, value := range view.Arguments {
		args = append(args, value)
	}
	args = append(args, view.WorkerName)
	raw, commandErr := s.layout.source.client.Eval(ctx, startParallelRunScript, view.Keys[:], args...).Result()
	if commandErr != nil {
		result, err = nil, ErrRunStartUnknown
	} else {
		result, err = parseParallelRunStartReply(raw, request.state.config.LeaseMillis)
	}
	completed = true
	return result, err
}

// parseParallelRunStartReply 业务作用：整体解释普通并行领取的真实回执，完整持久事实与尚未建立的本地执行资格分开交付。
// 参数说明：
// - raw：一次真实脚本回复，只接纳固定数组与文本，不执行任意对象方法。
// - leaseMillis：本次原请求冻结的租约毫秒，用于精确复验两个服务端时刻关系。
// 返回：已知单项拒绝或完整五字段成功；未知、额外字段、非共同精确域或不可能的普通分支码整体Unknown，无部分token。
func parseParallelRunStartReply(raw any, leaseMillis int64) (*RunStartResult, error) {
	return parseRunStartReply(raw, leaseMillis, false)
}

// parseRunStartReply 业务作用：按明确的普通并发类别整体解释领取回执，串行结果不能被并行入口当成可达分支。
// 参数说明：
// - raw：一次真实脚本响应，只接纳固定数组与文本。
// - leaseMillis：本次冻结租约毫秒，用于核对成功回执的精确时刻关系。
// - serial：仅为真时接纳BLOCKED与SKIPPED，始终拒绝Fanout专属结果。
// 返回：完整已知普通回执，非法或不可能结果整体Unknown，不授予本地Handler执行资格。
func parseRunStartReply(raw any, leaseMillis int64, serial bool) (*RunStartResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 5 {
		return nil, ErrRunStartUnknown
	}
	name, ok := fields[0].(string)
	if !ok {
		return nil, ErrRunStartUnknown
	}
	code, err := ParseRunStartCode(name)
	if err != nil {
		return nil, ErrRunStartUnknown
	}
	switch code {
	case RunStartNotCommitted, RunStartStaleAssignment, RunStartStateMismatch, RunStartContractMismatch:
		return nil, ErrRunStartUnknown
	}
	if !serial && (code == RunStartSkipped || code == RunStartBlocked) {
		return nil, ErrRunStartUnknown
	}
	if code != RunStartStarted && code != RunStartAdopted {
		if len(fields) != 1 {
			return nil, ErrRunStartUnknown
		}
		return &RunStartResult{
			description: &RunStartResultDescription{
				Code: code,
			},
		}, ErrRunStartRejected
	}
	if len(fields) != 5 {
		return nil, ErrRunStartUnknown
	}
	var numbers [4]int64
	for index, field := range fields[1:] {
		text, ok := field.(string)
		if !ok || len(text) == 0 || len(text) > 16 {
			return nil, ErrRunStartUnknown
		}
		value, err := runRecordInteger(text)
		if err != nil || value <= 0 {
			return nil, ErrRunStartUnknown
		}
		numbers[index] = value
	}
	if numbers[0] > math.MaxInt32 || leaseMillis > MaxPersistentInteger-numbers[2] || numbers[3] != numbers[2]+leaseMillis {
		return nil, ErrRunStartUnknown
	}
	return &RunStartResult{
		description: &RunStartResultDescription{
			Code:         code,
			Attempt:      int32(numbers[0]),
			AttemptToken: numbers[1],
			RedisNow:     numbers[2],
			LeaseUntil:   numbers[3],
		},
	}, nil
}
