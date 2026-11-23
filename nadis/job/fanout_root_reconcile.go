package job

import (
	"context"
	_ "embed"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"
)

var (
	ErrFanoutRootReconcileInput        = errors.New("nadis/job: fanout root reconciliation input rejected")
	ErrFanoutRootReconcileVerification = errors.New("nadis/job: fanout root reconciliation verification unavailable")
	ErrFanoutRootReconcileClosed       = errors.New("nadis/job: fanout root reconciliation admission closed")
	ErrFanoutRootReconcileRejected     = errors.New("nadis/job: fanout root reconciliation refused")
	ErrFanoutRootReconcileUnknown      = errors.New("nadis/job: fanout root reconciliation outcome unknown")
)

//go:embed lua/mark_fanout_root_reconciled.lua
var markFanoutRootReconciledTemplate string

var markFanoutRootReconciledScript = strings.Replace(markFanoutRootReconciledTemplate, "-- TERMINAL_OBSERVATION", readFanoutTerminalScript, 1)

type FanoutRootReconcileResult struct {
	Code         string
	ReconciledAt int64
	ExpireAt     int64
	RedisNow     int64
}

// MarkFanoutRootReconciled 业务作用：确认同一普通根已持久完成，再把桶对账证据与原回收时刻共同发布。
// 参数说明：
// - ctx：存活且剩余最多30秒的总预算，覆盖两槽复验、写入、解释和诊断的真实退出。
// - finished：同私有运行域已完整完成或只读采用的原普通根回执。
// 返回：首次对账、完整既有状态的只读采用或确定拒绝。发送后无法确认时保留未决并关闭受管新准入，不重放、不清桶或续期。
func (p *RuntimeProfile) MarkFanoutRootReconciled(ctx context.Context, finished *FanoutRootFinishResult) (result FanoutRootReconcileResult, err error) {
	if p == nil || p.state == nil {
		return result, ErrRuntimeProfile
	}
	s := p.state
	if finished == nil || finished.terminal == nil || finished.terminal.profile != s {
		return result, ErrFanoutRootReconcileInput
	}
	if err := layoutCallContext(ctx); err != nil {
		return result, err
	}
	if fanoutControlContextClosed(ctx) {
		return result, ErrFanoutRootReconcileClosed
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutRootReconciliation(ErrSourceBusy)
		return result, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = FanoutRootReconcileResult{}, ErrFanoutRootReconcileVerification
			if sent {
				err = ErrFanoutRootReconcileUnknown
			}
		}
		if err == ErrFanoutRootReconcileUnknown {
			// 对账标记可能已到达桶中，先阻止新工作继续采用未确认的回收状态，再输出诊断。
			protectFanoutHandlerUnsettled(ctx, true)
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeFanoutRootReconciliation(err)
	}()
	result, err = s.markFanoutRootReconciled(ctx, finished, &sent)
	completed = true
	return result, err
}

// markFanoutRootReconciled 业务作用：将近期桶终态绑定普通根已完成的独立证据，并回到原桶发布对账。
// 参数说明：
// - ctx：已取得来源额度的原预算。
// - finished：只定位原任务和结果的私有已知回执。
// - sent：记录是否已授权桶写入，供真实异常展开使用。
// 返回：完整桶对账事实或固定失败。任何跨槽读取不生成写入，桶拒绝不改写已完成的普通根。
func (s *runtimeProfileState) markFanoutRootReconciled(ctx context.Context, finished *FanoutRootFinishResult, sent *bool) (FanoutRootReconcileResult, error) {
	var empty FanoutRootReconcileResult
	k := &Keyspace{state: s.layout.keyspace}
	original := finished.terminal.description
	rootKey, err := k.FanoutRoot(original.FanoutID)
	if err != nil {
		return empty, ErrFanoutRootReconcileInput
	}
	deadline, _ := ctx.Deadline()
	budget := int64((time.Until(deadline) + time.Millisecond - 1) / time.Millisecond)
	if budget <= 0 || budget > MaxLayoutCallTimeout.Milliseconds() {
		return empty, ErrLayoutContext
	}
	current, err := s.readFanoutTerminal(ctx, k, original.FanoutID, rootKey)
	if err != nil {
		return empty, err
	}
	if current == nil || !sameFanoutTerminal(original, current.description) || finished.terminal.creation != current.creation {
		return empty, ErrFanoutRootReconcileVerification
	}
	v := current.description
	ordinaryKeys, ordinaryArgs, expected, err := s.fanoutRootFinishPacket(k, current, budget)
	if err != nil {
		return empty, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return empty, err
	}
	// 普通槽的确认只能走 OBSERVE，根不存在、尚在等待或半写时不得借对账重发终态。
	raw, err := s.layout.source.client.Eval(ctx, finishFanoutRootScript, ordinaryKeys, append(ordinaryArgs, "OBSERVE")...).Result()
	if ctx.Err() != nil {
		return empty, ErrLayoutContext
	}
	if err != nil {
		return empty, ErrFanoutRootReconcileVerification
	}
	ordinary, err := parseFanoutRootFinishReply(raw, current, expected, s.description.Config.RunRetentionMillis)
	if err != nil || ordinary == nil {
		return empty, ErrFanoutRootReconcileVerification
	}
	fact, before := ordinary.description, finished.description
	if (fact.Code != "ADOPTED" && fact.Code != "ALREADY_COMPLETED") || fact.State != before.State || fact.ResultCode != before.ResultCode ||
		fact.FinishedAt != before.FinishedAt || fact.ExpireAt != before.ExpireAt || fact.CompletionID != before.CompletionID {
		return empty, ErrFanoutRootReconcileVerification
	}
	drift := s.description.Config.ClockDriftAllowanceMillis
	script := markFanoutRootReconciledScript
	var keys []string
	var args []any
	if v.CreationTimedOut || v.CreationCancelled {
		script = nativeFanoutCreationTerminalScript
		keys, args, err = s.nativeFanoutCreationTerminalPacket(k, v, "RECONCILE")
		if err != nil {
			return empty, err
		}
		if v.CreationCancelled {
			script = nativeFanoutCreationCancelTerminalScript
			args = append(args, v.CancelReason)
		}
		proof := current.creation
		args = append(args, strconv.FormatInt(v.FinishedAt, 10), proof.snapshotID, proof.eventID, strconv.FormatInt(proof.built, 10),
			strconv.FormatInt(fact.RedisNow, 10), strconv.FormatInt(fact.FinishedAt, 10), strconv.FormatInt(budget, 10), strconv.FormatInt(v.RedisNow, 10))
		if v.CreationCancelled {
			keys, args, err = appendNativeCreationCancelRange(k, v, keys, args)
			if err != nil {
				return empty, err
			}
		}
	} else {
		keys, args, err = s.fanoutTerminalPacket(k, v)
		if err != nil {
			return empty, err
		}
		indexes, err := k.Fanout(v.Bucket)
		if err != nil {
			return empty, err
		}
		keys = append(keys, indexes.Roots)
		finishTime := strconv.FormatInt(fact.FinishedAt, 10)
		intent := framedJobDigest(ordinaryArgs[12].(string), finishTime, strconv.FormatInt(fact.ExpireAt, 10), fact.CompletionID)
		args = append(args, strconv.FormatInt(v.FinishedAt, 10), v.ErrorType, strconv.FormatInt(int64(v.SuccessCount), 10),
			strconv.FormatInt(int64(v.FailedCount), 10), strconv.FormatInt(int64(v.DeadCount), 10), strconv.FormatInt(int64(v.SkippedCount), 10),
			strconv.FormatInt(int64(v.CancelledCount), 10), strconv.FormatInt(fact.RedisNow, 10), finishTime,
			strconv.FormatInt(budget, 10), strconv.FormatInt(drift, 10), hex.EncodeToString(intent[:]), strconv.FormatInt(v.RedisNow, 10))
	}
	if err := layoutCallContext(ctx); err != nil {
		return empty, err
	}
	if fanoutControlContextClosed(ctx) {
		return empty, ErrFanoutRootReconcileClosed
	}
	*sent = true
	raw, err = s.layout.source.client.Eval(ctx, script, keys, args...).Result()
	if err != nil {
		return empty, ErrFanoutRootReconcileUnknown
	}
	return parseFanoutRootReconcileReply(raw, v, fact, drift)
}
