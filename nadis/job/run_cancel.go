package job

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
)

var (
	ErrRunCancelInput    = errors.New("nadis/job: run cancellation input rejected")
	ErrRunCancelRejected = errors.New("nadis/job: run cancellation refused")
	ErrRunCancelUnknown  = errors.New("nadis/job: run cancellation outcome unknown")
)

//go:embed lua/request_cancel.lua
var requestCancelScript string

// RequestCancel 业务作用：在原普通定义及来源内提交取消意图，运行中及Fanout创建、等待根仅发布协作信号，未开始Run才直接收口与交接队首。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的调用预算，覆盖真实命令、解释及最终日志。
// - definition：本profile原私有Keyspace的冻结普通定义，用于定位原任务分片，不要求调用方持有执行器租约。
// - runID：目标32字符小写hex身份，不从任意公开快照重建来源或索引键。
// 返回：完整取消、缺席或已完成回执；保护拒绝带固定回执及ErrRunCancelRejected。Unknown可能已写入全部或部分事实，不重发、不强停Handler或关闭借用来源。
func (p *RuntimeProfile) RequestCancel(ctx context.Context, definition *Definition, runID string) (result *RunCancelResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	// 取消不依赖旧owner，但必须保持原私有来源和普通角色，不能借任务名触及其它域或Fanout桶。
	if definition == nil || definition.state == nil || definition.state.source != s.layout.keyspace || definition.state.description.Trigger == TriggerFanoutOnly || !canonicalRunID(runID) {
		return nil, ErrRunCancelInput
	}
	if err = layoutCallContext(ctx); err != nil {
		return nil, err
	}
	k := &Keyspace{state: s.layout.keyspace}
	name := definition.state.description.Name
	shard, err := k.ScheduleShard(name)
	if err != nil {
		return nil, ErrRunCancelInput
	}
	indexes, err := k.Shard(shard)
	if err != nil {
		return nil, ErrRunCancelInput
	}
	run, err := k.Run(shard, runID)
	if err != nil {
		return nil, ErrRunCancelInput
	}
	jobKeys, err := k.Job(shard, name)
	if err != nil {
		return nil, ErrRunCancelInput
	}
	if err = p.Confirm(ctx); err != nil {
		s.observeRunCancel(nil, err)
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeRunCancel(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrRunCancelUnknown
		}
		s.observeRunCancel(result, err)
	}()
	s.recoverRunCancelCapacity()
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 控制字段与可能触达的有限队首在第一次写入前核对；发送后的未知不能被取消或本地期限抹去。
	raw, commandErr := s.layout.source.client.Eval(
		ctx,
		requestCancelScript,
		[]string{
			run,
			indexes.Visible,
			indexes.Leases,
			indexes.Waiting,
			indexes.Running,
			jobKeys.WaitQueue,
			indexes.Completion,
			jobKeys.Definition,
			indexes.Schedule,
		},
		runID, name,
		strconv.FormatInt(s.description.Config.RunRetentionMillis, 10),
		indexes.Prefix,
		s.layout.source.qualifier,
		strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10),
	).Result()
	if commandErr != nil {
		err = ErrRunCancelUnknown
	} else {
		result, err = parseRunCancelReply(raw)
	}
	completed = true
	return result, err
}

// parseRunCancelReply 业务作用：完整解释取消结局，协作信号不能被推断为业务已退出或终态已经完成。
// 参数说明：
// - raw：一次持久取消命令的完整回复。
// 返回：精确已知回执；OK只允许单字段或带-1/0的两字段，畸形或未知整体Unknown，不重放。
func parseRunCancelReply(raw any) (*RunCancelResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 2 {
		return nil, ErrRunCancelUnknown
	}
	text, ok := fields[0].(string)
	if !ok {
		return nil, ErrRunCancelUnknown
	}
	code, err := ParseRunCancelCode(text)
	if err != nil {
		return nil, ErrRunCancelUnknown
	}
	view := &RunCancelResultDescription{Code: code}
	if code != RunCancelOK {
		if len(fields) != 1 {
			return nil, ErrRunCancelUnknown
		}
		result := &RunCancelResult{description: view}
		if code == RunCancelNotFound || code == RunCancelAlreadyCompleted {
			return result, nil
		}
		return result, ErrRunCancelRejected
	}
	if len(fields) == 2 {
		wake, ok := fields[1].(string)
		if !ok || wake != "-1" && wake != "0" {
			return nil, ErrRunCancelUnknown
		}
		view.HasWake = true
		if wake == "-1" {
			view.WakeDelayMillis = -1
		}
	}
	return &RunCancelResult{description: view}, nil
}
