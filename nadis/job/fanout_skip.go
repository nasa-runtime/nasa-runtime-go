package job

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
	"strings"
)

var (
	ErrFanoutSkipInput        = errors.New("nadis/job: fanout skip request rejected")
	ErrFanoutSkipClosed       = errors.New("nadis/job: fanout skip admission closed")
	ErrFanoutSkipVerification = errors.New("nadis/job: fanout skip verification unavailable")
	ErrFanoutSkipStale        = errors.New("nadis/job: fanout skip observation is stale")
	ErrFanoutSkipRecord       = errors.New("nadis/job: fanout skip record rejected")
	ErrFanoutSkipUnknown      = errors.New("nadis/job: fanout skip outcome unknown")
)

//go:embed lua/skip_fanout_shard.lua
var skipFanoutShardScript string

var skipFanoutReceiptScript = strings.Replace(
	strings.Replace(retryFanoutReceiptScript, "-- RETIRE_FANOUT_INBOX", retireFanoutInboxScript, 1),
	"-- SKIP_FANOUT_SHARD", skipFanoutShardScript, 1,
)

// FanoutSkipResult 记录物理分片计入后的桶状态及同次时刻。其余分片尚未完成时 ExpireAt 为空。
type FanoutSkipResult struct {
	RootState     FanoutRootState
	TerminalCount int32
	RedisNow      int64
	ExpireAt      int64
}

// SkipFanoutReceipt 业务作用：按 BEST_EFFORT 裁决已耗尽的收件，并在最后一个同根物理分片完成时发布桶结果。
// 参数说明：
// - ctx：覆盖来源复验、同槽裁决及回复解释的总预算，剩余最多30秒。
// - request：当前回执耗尽对应的同来源观察，包含原消息、目标、重发计数及截止。
// 返回：当前分片计入后的根进展或确定拒绝；发出后无法确认则交付未决，并关闭关联业务准入。
func (p *RuntimeProfile) SkipFanoutReceipt(ctx context.Context, request *FanoutReceiptRetryRequest) (FanoutSkipResult, error) {
	if p == nil || p.state == nil {
		return FanoutSkipResult{}, ErrRuntimeProfile
	}
	if request == nil || request.state == nil {
		return FanoutSkipResult{}, ErrFanoutSkipInput
	}
	s := p.state
	keys, args, err := s.fanoutReceiptSkipPacket(request.state)
	if err != nil {
		return FanoutSkipResult{}, err
	}
	return s.skipFanoutShard(ctx, skipFanoutReceiptScript, keys, args, request.state.description.ShardTotal, request.state.description.ReceiptDeadlineAt)
}

// fanoutReceiptSkipPacket 业务作用：绑定同一桶的耗尽回执、原收件和逐物理片的聚合事实。
// 参数说明：
// - request：同私有来源与配置冻结的当前回执观察。
// 返回：有界聚合命令；策略、计数或身份冲突时在访问 Redis 前拒绝。
func (s *runtimeProfileState) fanoutReceiptSkipPacket(request *fanoutReceiptRetryRequestState) ([]string, []any, error) {
	d, cfg := request.description, s.description.Config
	if d.FailurePolicy != FanoutBestEffort || d.AssignmentEpoch != 0 ||
		d.ReceiptRetryCount != d.ReceiptMaxRetries || request.targetHeartbeatRevision <= 0 {
		return nil, nil, ErrFanoutSkipInput
	}
	keys, args, err := (&fanoutReceiptRetrierState{profile: s}).packet(request)
	if err != nil {
		return nil, nil, ErrFanoutSkipInput
	}
	k := &Keyspace{state: s.layout.keyspace}
	inbox, err := k.FanoutInbox(d.FanoutID, d.TargetNodeIdentity)
	if err != nil {
		return nil, nil, ErrFanoutSkipInput
	}
	runID, err := ShardRunID(d.FanoutID, d.Seq)
	if err != nil {
		return nil, nil, ErrFanoutSkipInput
	}
	keys = append(keys, inbox)
	for seq := int64(0); seq < int64(d.ShardTotal); seq++ {
		key, err := k.FanoutShard(d.FanoutID, seq)
		if err != nil {
			return nil, nil, ErrFanoutSkipInput
		}
		keys = append(keys, key)
	}
	args = append(args, runID, "SKIP",
		strconv.FormatInt(request.targetHeartbeatRevision, 10),
		strconv.FormatInt(cfg.FanoutRetentionMillis, 10),
		strconv.FormatInt(cfg.CompletionMaxLen, 10),
	)
	keys, args, err = boundedReassignmentPacket(keys, args, maxFanoutFinishPacketControlBytes)
	if err != nil {
		return nil, nil, ErrFanoutSkipInput
	}
	return keys, args, nil
}

// skipFanoutShard 业务作用：只在实际来源和当前控制准入仍成立时提交一次跳过，保留发送后的未决责任。
// 参数说明：
// - ctx：同次操作的上下文及关联工作准入。
// - script：核验原耗尽阶段并聚合物理结果的固定脚本。
// - keys：按原物理位置排列的同槽控制键。
// - args：口径固定的源、当前分片及聚合预算。
// - total：原根冻结的物理分片数。
// - due：当前观察冻结的最早合法裁决时刻。
// 返回：确定提交、陈旧或拒绝；发送后的异常和不完整回复都保持 Unknown。
func (s *runtimeProfileState) skipFanoutShard(ctx context.Context, script string, keys []string, args []any, total int32, due int64) (result FanoutSkipResult, err error) {
	if err := layoutCallContext(ctx); err != nil {
		return result, err
	}
	if fanoutControlContextClosed(ctx) {
		return result, ErrFanoutSkipClosed
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		return result, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = FanoutSkipResult{}, ErrFanoutSkipVerification
			if sent {
				err = ErrFanoutSkipUnknown
			}
		}
		if err == ErrFanoutSkipUnknown {
			// 同槽可能已经退出原收件或推进计数，关联执行必须先关闭，再由持久状态确认。
			protectFanoutHandlerUnsettled(ctx, true)
			protectOrdinaryUnknown(ctx, err)
		}
	}()
	if err = s.readFanoutDeliveryMarkers(ctx); err != nil {
		completed = true
		if err == ErrFanoutDeliveryVerification {
			err = ErrFanoutSkipVerification
		}
		return result, err
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return result, err
	}
	if fanoutControlContextClosed(ctx) {
		completed = true
		return result, ErrFanoutSkipClosed
	}
	// 当前分配和聚合顺序由同槽脚本复验。收到明确响应前，调用取消不能撤销这次提交。
	sent = true
	raw, commandErr := s.layout.source.client.Eval(ctx, script, keys, args...).Result()
	if commandErr != nil {
		err = ErrFanoutSkipUnknown
	} else {
		result, err = parseFanoutSkipReply(raw, total, due, s.description.Config.FanoutRetentionMillis)
	}
	completed = true
	return result, err
}

// parseFanoutSkipReply 业务作用：以同桶明确回复确认一个分片计数及根完成条件。
// 参数说明：
// - raw：跳过脚本的原始回复。
// - total：冻结根物理片数。
// - due：原分片已到期的时间下界。
// - retention：根关闭时应持有的完整保留期。
// 返回：有效聚合状态或确定拒绝；格式、时钟与计数有冲突时保留未决结局。
func parseFanoutSkipReply(raw any, total int32, due, retention int64) (FanoutSkipResult, error) {
	var empty FanoutSkipResult
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return empty, ErrFanoutSkipUnknown
	}
	code, _ := fields[0].(string)
	if len(fields) == 1 {
		switch code {
		case "STALE_ASSIGNMENT", "STALE_OBSERVATION", "ROOT_CLOSED", "DEADLINE_EXPIRED":
			return empty, ErrFanoutSkipStale
		case "LIMIT", "STORAGE_MISMATCH", "IDENTITY_MISMATCH", "CLOCK_MISMATCH", "RETENTION_LIMIT", "INTENT_MISMATCH",
			"COUNT_MISMATCH", "FENCING_REGRESSION":
			return empty, ErrFanoutSkipRecord
		}
	}
	if len(fields) != 5 || code != "OK" {
		return empty, ErrFanoutSkipUnknown
	}
	stateText, _ := fields[1].(string)
	state, stateErr := ParseFanoutRootState(stateText)
	count, countErr := fanoutDueNumber(fields[2])
	now, nowErr := fanoutDueNumber(fields[3])
	expire, expireErr := fanoutDueNumber(fields[4])
	if stateErr != nil || countErr != nil || nowErr != nil || expireErr != nil || count < 1 || count > int64(total) || now < due {
		return empty, ErrFanoutSkipUnknown
	}
	if count == int64(total) {
		if (state != FanoutRootPartialFailed && state != FanoutRootFailed) || now > MaxPersistentInteger-retention || expire != now+retention {
			return empty, ErrFanoutSkipUnknown
		}
	} else if state != FanoutRootWaitingChildren || expire != 0 {
		return empty, ErrFanoutSkipUnknown
	}
	return FanoutSkipResult{
		RootState:     state,
		TerminalCount: int32(count),
		RedisNow:      now,
		ExpireAt:      expire,
	}, nil
}
