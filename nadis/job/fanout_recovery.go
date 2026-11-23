package job

import (
	"context"
	_ "embed"
	"encoding/hex"
	"errors"
	"slices"
	"strconv"
	"strings"
)

var (
	ErrFanoutRecoveryInput     = errors.New("nadis/job: fanout recovery input rejected")
	ErrFanoutRecoveryClosed    = errors.New("nadis/job: fanout recovery admission closed")
	ErrFanoutRecoveryRejected  = errors.New("nadis/job: fanout recovery refused")
	ErrFanoutRecoveryUnknown   = errors.New("nadis/job: fanout recovery outcome unknown")
	ErrFanoutRecoveryUnsettled = errors.New("nadis/job: fanout recovery has an incomplete transition")
)

//go:embed lua/recover_fanout_shard.lua
var recoverFanoutShardTemplate string

var recoverFanoutShardScript = strings.Replace(recoverFanoutShardTemplate, "-- LEASE_OBSERVATION", readFanoutRecoveryLeaseScript, 1)

type FanoutRecoveryResult struct {
	State          State
	RedisNow       int64
	StartVisibleAt int64
	RootState      FanoutRootState
	ExpireAt       int64
}

// RecoverFanoutShard 业务作用：撤销原 Fanout 分片已到期的执行权，按根策略安排下次尝试或结算终态。
// 参数说明：
// - ctx：存活且剩余最多30秒的总预算，覆盖复验、实际命令、解释及诊断的真实退出。
// - lease：同一私有运行实例读取的到期租约，必须仍与当前持久权威相同。
// - definition：同布局并匹配原 Worker 合同的 FANOUT_ONLY 定义。根已处于 CANCELLING 时可为 nil。
// 返回：已确认的下一状态、恢复时刻和可选的桶终态。确定拒绝零写；已发送而无法确认时保留未决并保护受管准入。
func (p *RuntimeProfile) RecoverFanoutShard(ctx context.Context, lease *FanoutRecoveryLease, definition *Definition) (result FanoutRecoveryResult, err error) {
	if p == nil || p.state == nil {
		return result, ErrRuntimeProfile
	}
	s := p.state
	if lease == nil || lease.profile != s {
		return result, ErrFanoutRecoveryInput
	}
	if err := layoutCallContext(ctx); err != nil {
		return result, err
	}
	if fanoutControlContextClosed(ctx) {
		return result, ErrFanoutRecoveryClosed
	}
	keys, args, expected, delay, err := s.fanoutRecoveryPacket(lease, definition)
	if err != nil {
		return result, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutRecovery(ErrSourceBusy)
		return result, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = FanoutRecoveryResult{}, ErrFanoutRecoveryLeaseRead
			if sent {
				err = ErrFanoutRecoveryUnknown
			}
		}
		if err == ErrFanoutRecoveryUnknown {
			// 撤权可能已经发生，先保护共享的新执行入口和原责任，再输出诊断。
			protectFanoutHandlerUnsettled(ctx, true)
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeFanoutRecovery(err)
	}()
	if err := s.readFanoutDeliveryMarkers(ctx); err != nil {
		completed = true
		if err == ErrFanoutDeliveryVerification {
			err = ErrFanoutRecoveryLeaseRead
		}
		return result, err
	}
	if err := layoutCallContext(ctx); err != nil {
		completed = true
		return result, err
	}
	if fanoutControlContextClosed(ctx) {
		completed = true
		return result, ErrFanoutRecoveryClosed
	}
	// 恢复只提交一次，并在撤权所在的原槽中重新核对观察时的全部控制事实。
	sent = true
	raw, commandErr := s.layout.source.client.Eval(ctx, recoverFanoutShardScript, keys, args...).Result()
	if commandErr != nil {
		err = ErrFanoutRecoveryUnknown
	} else {
		result, err = parseFanoutRecoveryReply(raw, lease.description, expected, delay, s.description.Config.FanoutRetentionMillis)
	}
	completed = true
	return result, err
}

// fanoutRecoveryPacket 业务作用：将原到期租约与冻结的 Worker 恢复策略绑定，按可预见下一状态派生有界同槽写入范围。
// 参数说明：
// - lease：私有原到期见证及精确旧尝试定位。
// - definition：本布局相容的恢复策略，取消收敛可省略。
// 返回：同槽键、参数、预期下一状态和原重试延迟；不成立时不发远端命令。
func (s *runtimeProfileState) fanoutRecoveryPacket(lease *FanoutRecoveryLease, definition *Definition) ([]string, []any, State, int64, error) {
	v := lease.description
	var maxAttempts int32
	var delay int64
	if definition != nil {
		if definition.state == nil || definition.state.source != s.layout.keyspace {
			return nil, nil, 0, 0, ErrFanoutRecoveryInput
		}
		d := definition.state.description
		codec, err := v.WireCodec.WireName()
		if err != nil || d.Trigger != TriggerFanoutOnly || d.WorkerName != v.WorkerName || d.ContractRevision != v.ContractRevision ||
			d.SchemaID != v.SchemaID || !slices.Contains(strings.Split(d.WireCodecs, ","), codec) || d.MaxAttempts <= 0 ||
			d.RetryDelayMillis <= 0 || d.RetryDelayMillis > MaxPersistentInteger {
			return nil, nil, 0, 0, ErrFanoutRecoveryInput
		}
		maxAttempts, delay = d.MaxAttempts, d.RetryDelayMillis
	} else if v.RootState != FanoutRootCancelling {
		// Worker 契约缺席时只允许继续原取消责任，不能由缺省配置开放新尝试。
		return nil, nil, 0, 0, ErrFanoutRecoveryInput
	}
	next := StateDead
	switch {
	case v.RootState == FanoutRootCancelling:
		next = StateCancelled
	case v.Attempt < maxAttempts && v.FailurePolicy == FanoutReassignOnFailure:
		next = StateAwaitingCapability
	case v.Attempt < maxAttempts:
		next = StateReceived
	}
	k := &Keyspace{state: s.layout.keyspace}
	entry := FanoutDueEntry{
		FanoutID: v.FanoutID,
		Seq:      v.Seq,
		DueAt:    v.LeaseUntil,
	}
	keys, args, err := s.fanoutRecoveryLeasePacket(k, v.Bucket, entry, v.RedisNow)
	if err != nil {
		return nil, nil, 0, 0, ErrFanoutRecoveryInput
	}
	idx, err := k.Fanout(v.Bucket)
	if err != nil {
		return nil, nil, 0, 0, ErrFanoutRecoveryInput
	}
	keys = append(keys, idx.Roots, idx.Completion, idx.GC)
	if next == StateDead || next == StateCancelled {
		for seq := range v.ShardTotal {
			key, err := k.FanoutShard(v.FanoutID, int64(seq))
			if err != nil {
				return nil, nil, 0, 0, ErrFanoutRecoveryInput
			}
			keys = append(keys, key)
		}
	}
	for _, value := range lease.proof {
		args = append(args, value)
	}
	cfg := s.description.Config
	attemptLimit, retryDelay := strconv.FormatInt(int64(maxAttempts), 10), strconv.FormatInt(delay, 10)
	fields := []string{"fanout-lease-recovery", s.description.Fingerprint, v.FanoutID, strconv.FormatInt(v.Seq, 10),
		strconv.FormatInt(v.LeaseUntil, 10), attemptLimit, retryDelay}
	intent := framedJobDigest(append(fields, lease.proof[:]...)...)
	args = append(args, attemptLimit, retryDelay, strconv.FormatInt(cfg.FanoutRetentionMillis, 10),
		strconv.FormatInt(cfg.CompletionMaxLen, 10), hex.EncodeToString(intent[:]))
	return keys, args, next, delay, nil
}
