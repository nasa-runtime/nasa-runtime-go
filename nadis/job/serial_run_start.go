package job

import (
	"context"
	_ "embed"
)

//go:embed lua/start_serial_run.lua
var startSerialRunScript string

// StartSerialRun 业务作用：在冻结来源和运行参数内执行一次普通串行Run持久领取，保留attempt、单调token、租约及消息处理的真实回执。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总调用；来源额度保留到真实命令、解释和终态日志退出。
// - request：本profile原私有来源及完整运行参数的冻结普通领取请求，定义须为SERIAL_QUEUE或DISCARD_IF_RUNNING。
// 返回：完整持久回执；已知不领取带回执及ErrRunStartRejected，失败或畸形回执为nil及Unknown，可能已写入部分事实。完整ACK不因随后取消丢失；不自动重发、不执行Handler、不建立本地租约监督或授予并发业务槽。
func (p *RuntimeProfile) StartSerialRun(ctx context.Context, request *RunStartRequest) (result *RunStartResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || request.state.declaration.keyspace != s.layout.keyspace || request.state.config != s.description.Config || (request.state.declaration.definition.description.Concurrency != ConcurrencySerialQueue && request.state.declaration.definition.description.Concurrency != ConcurrencyDiscardIfRunning) {
		return nil, ErrRunStartRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	// 共同布局和运行参数须先确认；固定命令不能越过另一份合同的拒绝或未知结局。
	if err := p.Confirm(ctx); err != nil {
		s.observeSerialRunStart(nil, err)
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeSerialRunStart(nil, ErrSourceBusy)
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
		// 串行槽或派发可能已改变，先保护同节点其它阶段，不能等待未知诊断输出。
		protectOrdinaryUnknown(ctx, err)
		s.observeSerialRunStart(result, err)
	}()
	if decision := s.serialStartBusy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob serial run claim capacity recovered",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "serial_run_start",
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
	raw, commandErr := s.layout.source.client.Eval(ctx, startSerialRunScript, view.Keys[:], args...).Result()
	if commandErr != nil {
		result, err = nil, ErrRunStartUnknown
	} else {
		result, err = parseRunStartReply(raw, request.state.config.LeaseMillis, true)
	}
	completed = true
	return result, err
}
