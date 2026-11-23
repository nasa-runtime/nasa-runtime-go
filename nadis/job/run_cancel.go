package job

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
	"strings"
	"time"
)

var (
	ErrRunCancelInput    = errors.New("nadis/job: run cancellation input rejected")
	ErrRunCancelRejected = errors.New("nadis/job: run cancellation refused")
	ErrRunCancelUnknown  = errors.New("nadis/job: run cancellation outcome unknown")
)

//go:embed lua/request_cancel.lua
var requestCancelScript string

// RequestCancel 业务作用：在原普通定义及来源内提交取消意图，协作通知运行者，接续原生 Fanout 桶取消，或结束未开始的 Run。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的调用预算，覆盖真实命令、解释及最终日志。
// - definition：本profile原私有Keyspace的冻结普通定义，用于定位原任务分片，不要求调用方持有执行器租约。
// - runID：目标32字符小写hex身份，不从任意公开快照重建来源或索引键。
// 返回：已确认的普通取消、缺席或已完成回执。原生桶协调失败时同时返回已确认的普通回执和对应错误；未决写入保留原责任。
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
	keys := []string{
		run, indexes.Visible, indexes.Leases, indexes.Waiting, indexes.Running,
		jobKeys.WaitQueue, indexes.Completion, jobKeys.Definition, indexes.Schedule,
	}
	args := []any{
		runID, name,
		strconv.FormatInt(s.description.Config.RunRetentionMillis, 10),
		indexes.Prefix,
		s.layout.source.qualifier,
		strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10),
	}
	// 控制字段与可能触达的有限队首在第一次写入前核对；发送后的未知不能被取消或本地期限抹去。
	raw, commandErr := s.layout.source.client.Eval(ctx, requestCancelScript, keys, args...).Result()
	if commandErr != nil {
		err = ErrRunCancelUnknown
	} else if fields, ok := raw.([]any); ok && len(fields) > 0 && fields[0] == "NATIVE_FANOUT" {
		result, err = s.confirmNativeRunCancel(ctx, RunRecordDescription{
			Qualifier: s.layout.source.qualifier,
			JobName:   name,
			RunID:     runID,
			Shard:     shard,
		}, indexes.Fences, keys, args, fields)
	} else {
		result, err = parseRunCancelReply(raw)
	}
	completed = true
	return result, err
}

// confirmNativeRunCancel 业务作用：向同一原生普通尝试写入协作信号，并把确认的原范围交给桶取消。
// 参数说明：
// - ctx：保留原调用来源额度的剩余期限。
// - run：从冻结定义派生的原普通根及调度分片。
// - fences：普通分片的 fence 键。
// - keys：普通取消命令绑定的同槽键。
// - args：原普通取消的身份、来源与保留参数。
// - fields：首次脚本尚未写入信号时返回的原尝试坐标。
// 返回：普通信号确定后交付完整确认及原桶协调结果。旧尝试和普通写入未决时不会进入桶。
func (s *runtimeProfileState) confirmNativeRunCancel(ctx context.Context, run RunRecordDescription, fences string,
	keys []string, args []any, fields []any,
) (*RunCancelResult, error) {
	if len(fields) != 9 {
		return nil, ErrRunCancelUnknown
	}
	var coords [8]string
	for i, value := range fields[1:] {
		text, ok := value.(string)
		if !ok {
			return nil, ErrRunCancelUnknown
		}
		coords[i] = text
	}
	attempt, attemptErr := fanoutDueNumber(coords[1])
	token, tokenErr := fanoutDueNumber(coords[4])
	creation, creationErr := fanoutDueNumber(coords[6])
	fanoutID, identityErr := FanoutID(run.RunID, attempt)
	if attemptErr != nil || identityErr != nil || coords[0] != fanoutID || !canonicalRunID(coords[3]) {
		return parseRunCancelReply([]any{"IDENTITY_MISMATCH"})
	}
	if tokenErr != nil || token <= 0 || creationErr != nil || creation <= 0 {
		return parseRunCancelReply([]any{"STORAGE_MISMATCH"})
	}
	due := creation
	switch coords[2] {
	case "FANOUT_CREATING":
		parts := strings.SplitN(coords[5], ":", 4)
		if len(parts) != 3 || coords[7] != "" {
			return parseRunCancelReply([]any{"STORAGE_MISMATCH"})
		}
		owner, err := NewExecutorIdentity(parts[0], parts[1], parts[2])
		if err != nil || owner.state.description.ExecutorID != coords[5] {
			return parseRunCancelReply([]any{"STORAGE_MISMATCH"})
		}
	case "WAITING_CHILDREN":
		wait, err := fanoutDueNumber(coords[7])
		if coords[5] != "" || err != nil || wait <= 0 {
			return parseRunCancelReply([]any{"STORAGE_MISMATCH"})
		}
		due = wait
	default:
		return nil, ErrRunCancelUnknown
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	deadline, _ := ctx.Deadline()
	budget := time.Until(deadline).Milliseconds()
	if budget <= 0 {
		return nil, ErrLayoutContext
	}
	for _, value := range coords {
		args = append(args, value)
	}
	// 先在普通槽复验原尝试、索引与权威并持久发布信号，随后才取得关闭桶所需的同次证据。
	raw, err := s.layout.source.client.Eval(ctx, requestCancelScript, append(keys, fences), args...).Result()
	if err != nil {
		return nil, ErrRunCancelUnknown
	}
	ack, ok := raw.([]any)
	if !ok || len(ack) == 0 || ack[0] != "NATIVE_SIGNAL" {
		result, err := parseRunCancelReply(raw)
		if err == nil && result.description.Code == RunCancelOK {
			return nil, ErrRunCancelUnknown
		}
		return result, err
	}
	if len(ack) != 3 {
		return nil, ErrRunCancelUnknown
	}
	observed, timeErr := fanoutDueNumber(ack[1])
	total, totalErr := fanoutDueNumber(ack[2])
	if timeErr != nil || observed <= 0 || totalErr != nil || total <= 0 || total > int64(s.description.Config.FanoutMaxMembers) {
		return nil, ErrRunCancelUnknown
	}
	run.FanoutID, run.SnapshotID, run.RootAttempt = fanoutID, coords[3], int32(attempt)
	result := &RunCancelResult{
		description: &RunCancelResultDescription{
			Code: RunCancelOK,
		},
	}
	code, err := s.startNativeFanoutCancellation(ctx, nativeFanoutCancellationScope{
		run:      run,
		total:    total,
		due:      due,
		observed: observed,
		budget:   budget,
		reason:   "CANCEL_REQUESTED",
	})
	if err == ErrFanoutTerminalCoordination && code == "" {
		return result, nil
	}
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
