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

var skipFanoutReceiptScript = assembleFanoutSkipScript(retryFanoutReceiptScript)
var skipReassignedFanoutReceiptScript = assembleFanoutSkipScript(retryReassignedFanoutReceiptScript)
var skipFanoutReadyScript = assembleFanoutSkipScript(promoteFanoutReadyScript)
var skipReassignedFanoutReadyScript = assembleFanoutSkipScript(promoteReassignedFanoutReadyScript)

// assembleFanoutSkipScript 业务作用：让原收件和 Ready 的不同耗尽门禁共用安全撤旧及物理终态聚合。
// 参数说明：
// - template：已核对当前阶段的一种固定脚本。
// 返回：可在同槽撤旧并计入结果的脚本，日常重发和唤醒仍沿各自的入口。
func assembleFanoutSkipScript(template string) string {
	script := strings.Replace(template, "-- RETIRE_FANOUT_INBOX", retireFanoutInboxScript, 1)
	return strings.Replace(script, "-- SKIP_FANOUT_SHARD", skipFanoutShardScript, 1)
}

// FanoutSkipResult 记录物理分片计入后的桶状态及同次时刻。其余分片尚未完成时 ExpireAt 为零。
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
	d := request.state.description
	script := skipFanoutReceiptScript
	if d.AssignmentEpoch > 0 {
		script = skipReassignedFanoutReceiptScript
	}
	return s.skipFanoutShard(ctx, script, keys, args, d.ShardTotal, d.ReceiptDeadlineAt)
}

// SkipFanoutReady 业务作用：按 BEST_EFFORT 裁决监视器确认的普通启动超时，结束尚未取得新执行权的原分片。
// 参数说明：
// - ctx：覆盖来源复验、同槽裁决及回复解释的总预算，剩余最多30秒。
// - request：对应普通唤醒耗尽的同来源 Ready 观察，须保留原尝试、消息、计数和可见时刻。
// 返回：分片一次性计入后的根进展；存在容量证据、已取得新执行权或观察过期时拒绝。无法确认的提交保持未决。
func (p *RuntimeProfile) SkipFanoutReady(ctx context.Context, request *FanoutReadyPromotionRequest) (FanoutSkipResult, error) {
	return p.skipFanoutReady(ctx, request, 0, 0)
}

// skipFanoutReady 业务作用：使用同一原桶聚合处理普通启动超时或已复核的容量失联。
// 参数说明：
// - ctx：覆盖来源复验及写入的实际总预算。
// - request：同一来源的原 Ready 耗尽观察。
// - selectedAt：容量失联最后一次兼容集合的登记时刻，普通超时为零。
// - budget：自最终登记复查开始允许消耗的毫秒数，普通超时为零。
// 返回：缺席证据仍可用且原 Ready 尚未取得执行权时跳过；原观察变化或写入未知时保留确定错误。
func (p *RuntimeProfile) skipFanoutReady(ctx context.Context, request *FanoutReadyPromotionRequest, selectedAt, budget int64) (FanoutSkipResult, error) {
	if p == nil || p.state == nil {
		return FanoutSkipResult{}, ErrRuntimeProfile
	}
	if request == nil || request.state == nil || request.state.reopenCapacity {
		return FanoutSkipResult{}, ErrFanoutSkipInput
	}
	s := p.state
	d := request.state.description
	if d.FailurePolicy != FanoutBestEffort || d.ReadyWakeupCount < d.ReadyMaxWakeups {
		return FanoutSkipResult{}, ErrFanoutSkipInput
	}
	keys, args, err := (&fanoutReadyPromoterState{profile: s}).packet(request.state)
	if err != nil {
		return FanoutSkipResult{}, ErrFanoutSkipInput
	}
	cfg := s.description.Config
	operation := "SKIP"
	if selectedAt > 0 {
		if budget <= 0 || budget > 30000 {
			return FanoutSkipResult{}, ErrLayoutContext
		}
		operation = "SKIP_CAPACITY_TARGET_LOST"
	}
	args = append(args, operation, strconv.FormatInt(cfg.FanoutRetentionMillis, 10), strconv.FormatInt(cfg.CompletionMaxLen, 10))
	if selectedAt > 0 {
		args = append(args, strconv.FormatInt(selectedAt, 10), strconv.FormatInt(cfg.ClockDriftAllowanceMillis, 10), strconv.FormatInt(budget, 10))
	}
	keys, args, err = s.fanoutSkipPacket(keys, args, d.FanoutID, d.ShardTotal)
	if err != nil {
		return FanoutSkipResult{}, err
	}
	script := skipFanoutReadyScript
	if d.AssignmentEpoch > 0 {
		script = skipReassignedFanoutReadyScript
	}
	return s.skipFanoutShard(ctx, script, keys, args, d.ShardTotal, d.StartVisibleAt)
}

// fanoutReceiptSkipPacket 业务作用：绑定同一桶的耗尽回执、原收件和逐物理片的聚合事实。
// 参数说明：
// - request：同私有来源与配置冻结的当前回执观察。
// 返回：有界聚合命令；策略、计数或身份冲突时在访问 Redis 前拒绝。
func (s *runtimeProfileState) fanoutReceiptSkipPacket(request *fanoutReceiptRetryRequestState) ([]string, []any, error) {
	d, cfg := request.description, s.description.Config
	if d.FailurePolicy != FanoutBestEffort || d.ReceiptRetryCount != d.ReceiptMaxRetries || request.targetHeartbeatRevision <= 0 {
		return nil, nil, ErrFanoutSkipInput
	}
	keys, args, err := (&fanoutReceiptRetrierState{profile: s}).packet(request)
	if err != nil {
		return nil, nil, ErrFanoutSkipInput
	}
	if d.AssignmentEpoch == 0 {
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
		args = append(args, runID)
	}
	args = append(args, "SKIP",
		strconv.FormatInt(request.targetHeartbeatRevision, 10),
		strconv.FormatInt(cfg.FanoutRetentionMillis, 10),
		strconv.FormatInt(cfg.CompletionMaxLen, 10),
	)
	return s.fanoutSkipPacket(keys, args, d.FanoutID, d.ShardTotal)
}

// fanoutSkipPacket 业务作用：为跳过决策追加同一桶的完整原序物理片，使聚合按实际状态逐类核对。
// 参数说明：
// - keys：当前耗尽阶段的十个原控制键。
// - args：已冻结当前阶段的写入参数。
// - fanoutID：经过原阶段验证的根身份。
// - total：原根冻结的物理片数。
// 返回：完整有界的同槽控制命令；坐标派生或字节数不成立时拒绝。
func (s *runtimeProfileState) fanoutSkipPacket(keys []string, args []any, fanoutID string, total int32) ([]string, []any, error) {
	k := &Keyspace{state: s.layout.keyspace}
	for seq := int64(0); seq < int64(total); seq++ {
		key, err := k.FanoutShard(fanoutID, seq)
		if err != nil {
			return nil, nil, ErrFanoutSkipInput
		}
		keys = append(keys, key)
	}
	keys, args, err := boundedReassignmentPacket(keys, args, maxFanoutFinishPacketControlBytes)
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
