package job

import (
	"context"
	_ "embed"
	"encoding/hex"
	"errors"
	"strconv"
	"time"
)

var (
	ErrFanoutRootFinishInput        = errors.New("nadis/job: fanout ordinary root finish input rejected")
	ErrFanoutRootFinishVerification = errors.New("nadis/job: fanout ordinary root terminal verification unavailable")
	ErrFanoutRootFinishRejected     = errors.New("nadis/job: fanout ordinary root finish refused")
	ErrFanoutRootFinishClosed       = errors.New("nadis/job: fanout ordinary root finish admission closed")
	ErrFanoutRootFinishUnknown      = errors.New("nadis/job: fanout ordinary root finish outcome unknown")
)

//go:embed lua/finish_fanout_root.lua
var finishFanoutRootScript string

type FanoutRootFinishDescription struct {
	Code         string
	State        State
	ResultCode   string
	FinishedAt   int64
	ExpireAt     int64
	RedisNow     int64
	CompletionID string
	NextRunID    string
	HandoffCount int32
	Reaping      bool
}

type FanoutRootFinishResult struct {
	terminal    *FanoutTerminalRecord
	description FanoutRootFinishDescription
}

// FinishFanoutRoot 业务作用：将同一 Fanout 的已核实桶内结果回填到原普通根，沿原串行槽有界交接后继。
// 参数说明：
// - ctx：存活且剩余最多30秒的共同预算，覆盖事实复验、回填写入、解释和诊断。
// - terminal：同一私有运行声明取得的不可变桶内终态观察，只在完整复验后可用于回填。
// 返回：首次结果、原普通终态的只读采用或确定拒绝。发送后未知先关闭原工作链新准入，普通根完成与桶内对账分别确认。
func (p *RuntimeProfile) FinishFanoutRoot(ctx context.Context, terminal *FanoutTerminalRecord) (result *FanoutRootFinishResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if terminal == nil || terminal.profile != s {
		return nil, ErrFanoutRootFinishInput
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	if fanoutControlContextClosed(ctx) {
		return nil, ErrFanoutRootFinishClosed
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutRootFinish(ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutRootFinishVerification
			if sent {
				err = ErrFanoutRootFinishUnknown
			}
		}
		if err == ErrFanoutRootFinishUnknown {
			// 终态、事件和串行交接可能仅部分发布，任何其它阶段取得新任务前先保留保护事实。
			protectFanoutHandlerUnsettled(ctx, true)
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeFanoutRootFinish(err)
	}()
	result, err = s.finishFanoutRoot(ctx, terminal, &sent)
	completed = true
	return result, err
}

// finishFanoutRoot 业务作用：先复验完整桶内终态，再用当前普通槽完成原根；两段事实各自在原槽成立。
// 参数说明：
// - ctx：已持有来源额度的原预算。
// - terminal：调用方观察的同源终态。
// - sent：发送边界，异常展开时据此区分仅观察失败与可能已写。
// 返回：当前完成事实或固定拒绝，不重试命令、不改变桶内保留和回收资格。
func (s *runtimeProfileState) finishFanoutRoot(ctx context.Context, terminal *FanoutTerminalRecord, sent *bool) (*FanoutRootFinishResult, error) {
	k := &Keyspace{state: s.layout.keyspace}
	original := terminal.description
	rootKey, err := k.FanoutRoot(original.FanoutID)
	if err != nil {
		return nil, ErrFanoutRootFinishInput
	}
	deadline, _ := ctx.Deadline()
	budget := int64((time.Until(deadline) + time.Millisecond - 1) / time.Millisecond)
	if budget <= 0 || budget > MaxLayoutCallTimeout.Milliseconds() {
		return nil, ErrLayoutContext
	}
	// 旧观察只能定位，桶内根和所有分片必须按原结果再核验，避免以已撤销或替换的状态推进普通槽。
	current, err := s.readFanoutTerminal(ctx, k, original.FanoutID, rootKey)
	if err != nil {
		return nil, err
	}
	if current == nil {
		return nil, ErrFanoutRootFinishVerification
	}
	v := current.description
	if !sameFanoutTerminal(original, v) || terminal.creation != current.creation {
		return nil, ErrFanoutRootFinishVerification
	}
	keys, args, finish, err := s.fanoutRootFinishPacket(k, current, budget)
	if err != nil {
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	if fanoutControlContextClosed(ctx) {
		return nil, ErrFanoutRootFinishClosed
	}
	*sent = true
	raw, err := s.layout.source.client.Eval(ctx, finishFanoutRootScript, keys, args...).Result()
	if err != nil {
		return nil, ErrFanoutRootFinishUnknown
	}
	return parseFanoutRootFinishReply(raw, current, finish, s.description.Config.RunRetentionMillis)
}

type fanoutOrdinaryOutcome struct {
	state      State
	resultCode string
	errorType  string
}

// fanoutRootFinishPacket 业务作用：把同一桶结果绑定到原普通槽的固定键与跨节点时钟预算。
// 参数说明：
// - k：来源与布局已经冻结的 Keyspace。
// - terminal：同一次桶内核验取得的终态，原生提交前终态须附原完成事件。
// - budget：复验开始前的剩余预算毫秒，不为后续普通槽重置。
// 返回：同槽键、固定控制参数与预期普通根结果。派生失败不发送任何写入。
func (s *runtimeProfileState) fanoutRootFinishPacket(k *Keyspace, terminal *FanoutTerminalRecord, budget int64) ([]string, []any, fanoutOrdinaryOutcome, error) {
	v := terminal.description
	shard, err := k.Shard(v.RootScheduleShard)
	if err != nil {
		return nil, nil, fanoutOrdinaryOutcome{}, ErrFanoutRootFinishInput
	}
	definition, err := k.Job(v.RootScheduleShard, v.RootJobName)
	if err != nil {
		return nil, nil, fanoutOrdinaryOutcome{}, ErrFanoutRootFinishInput
	}
	key, err := k.Run(v.RootScheduleShard, v.RootRunID)
	if err != nil {
		return nil, nil, fanoutOrdinaryOutcome{}, ErrFanoutRootFinishInput
	}
	stateName, err := v.State.WireName()
	if err != nil {
		return nil, nil, fanoutOrdinaryOutcome{}, ErrFanoutRootFinishInput
	}
	finish := fanoutOrdinaryOutcome{
		state:      StateFailed,
		resultCode: stateName,
		errorType:  v.ErrorType,
	}
	if v.CancelReason == "WAIT_TIMEOUT" || v.CancelReason == "JOB_DELETED" {
		finish.errorType = v.CancelReason
	}
	if v.State == FanoutRootSucceeded {
		finish.state = StateSucceeded
	} else if v.State == FanoutRootCancelled && finish.errorType != "WAIT_TIMEOUT" {
		finish.state = StateCancelled
	}
	if finish.errorType == "JOB_DELETED" {
		finish.resultCode = "JOB_DELETED"
	}
	ordinary, err := finish.state.WireName()
	if err != nil {
		return nil, nil, fanoutOrdinaryOutcome{}, ErrFanoutRootFinishInput
	}
	keys := []string{key, shard.Waiting, shard.Running, shard.Visible, definition.WaitQueue, shard.Completion,
		definition.Definition, shard.Leases, shard.Fences, shard.Reaping}
	config := s.description.Config
	attempt := strconv.FormatInt(int64(v.RootAttempt), 10)
	count := strconv.FormatInt(int64(v.ShardTotal), 10)
	identity := []string{v.Qualifier, v.Namespace, v.FanoutID, v.RootRunID, v.RootJobName, attempt, count,
		stateName, finish.errorType, v.CancelReason, strconv.FormatInt(v.FinishedAt, 10), strconv.FormatInt(v.ExpireAt, 10)}
	if v.CreationTimedOut || v.CreationCancelled {
		identity = append(identity, terminal.creation.snapshotID, terminal.creation.eventID, strconv.FormatInt(terminal.creation.built, 10))
	}
	intent := framedJobDigest(identity...)
	args := []any{v.RootRunID, v.FanoutID, attempt, stateName, finish.errorType,
		strconv.FormatInt(config.FanoutMaxWaitMillis, 10), v.CancelReason, v.RootJobName, strconv.FormatInt(config.RunRetentionMillis, 10),
		strconv.FormatInt(config.VisibilityTimeoutMillis, 10), shard.Prefix, v.Qualifier, hex.EncodeToString(intent[:]), ordinary, finish.resultCode,
		strconv.FormatInt(v.RedisNow, 10), strconv.FormatInt(budget, 10), strconv.FormatInt(config.ClockDriftAllowanceMillis, 10),
		strconv.FormatInt(config.CompletionMaxLen, 10), count}
	if v.CreationTimedOut {
		args = append(args, "NATIVE_CREATION", terminal.creation.snapshotID, terminal.creation.eventID)
	} else if v.CreationCancelled {
		args = append(args, "NATIVE_CREATION_CANCEL", terminal.creation.snapshotID, terminal.creation.eventID)
	}
	return keys, args, finish, nil
}
