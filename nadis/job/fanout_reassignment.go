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
	ErrFanoutReassignmentClosed            = errors.New("nadis/job: fanout reassignment admission closed")
	ErrFanoutReassignmentVerification      = errors.New("nadis/job: fanout reassignment verification unavailable")
	ErrFanoutReassignmentStale             = errors.New("nadis/job: fanout reassignment is stale")
	ErrFanoutReassignmentRecord            = errors.New("nadis/job: fanout reassignment record rejected")
	ErrFanoutReassignmentExpired           = errors.New("nadis/job: fanout reassignment target window expired")
	ErrFanoutReassignmentUnknown           = errors.New("nadis/job: fanout reassignment outcome unknown")
	ErrFanoutReassignmentCapacityExhausted = errors.New("nadis/job: fanout capacity reassignment quota exhausted")
)

//go:embed lua/reassign_fanout_shard.lua
var reassignFanoutShardScript string

//go:embed lua/retire_fanout_inbox.lua
var retireFanoutInboxScript string

var reassignReadyFanoutShardScript = strings.Replace(promoteFanoutReadyScript, "-- RETIRE_FANOUT_INBOX", retireFanoutInboxScript, 1)
var reassignCurrentReadyFanoutShardScript = strings.Replace(promoteReassignedFanoutReadyScript, "-- RETIRE_FANOUT_INBOX", retireFanoutInboxScript, 1)
var reassignReceiptFanoutShardScript = strings.Replace(retryFanoutReceiptScript, "-- RETIRE_FANOUT_INBOX", retireFanoutInboxScript, 1)
var reassignCurrentReceiptFanoutShardScript = strings.Replace(retryReassignedFanoutReceiptScript, "-- RETIRE_FANOUT_INBOX", retireFanoutInboxScript, 1)

// FanoutReassignmentResult 记录当前桶确认的分配代次、时刻与能力等待状态；只有建立新代次后才进入投递。
type FanoutReassignmentResult struct {
	AssignmentEpoch    int64
	AssignmentCount    int32
	RedisNow           int64
	AwaitingCapability bool
}

// ReassignFanoutShard 业务作用：处理能力等待、回执耗尽、启动超时或容量耗尽，撤销失效收件和截止并推进兼容新目标或独立等待。
// 参数说明：
// - ctx：存活且剩余最多30秒的总预算，覆盖布局、当前登记、同桶写入及解释。
// - request：同一私有运行实例冻结的失败或容量改派意图，要求原目标、原代次及当前新目标仍成立。
// 返回：已建立新代次、已退出原目标进入能力等待或确定拒绝。发送后结局不明时保留未决，须按原持久证据核对。
func (p *RuntimeProfile) ReassignFanoutShard(ctx context.Context, request *FanoutReassignmentRequest) (result FanoutReassignmentResult, err error) {
	if p == nil || p.state == nil {
		return result, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.profile != s || request.contract != rootSnapshotContract(request.root) {
		return result, ErrFanoutReassignmentInput
	}
	if err := layoutCallContext(ctx); err != nil {
		return result, err
	}
	if fanoutControlContextClosed(ctx) {
		return result, ErrFanoutReassignmentClosed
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
			result, err = FanoutReassignmentResult{}, ErrFanoutReassignmentVerification
			if sent {
				err = ErrFanoutReassignmentUnknown
			}
		}
		if err == ErrFanoutReassignmentUnknown {
			// 旧消息可能已撤销或新代次已经发布，先关闭关联准入并保留真实未决责任。
			protectFanoutHandlerUnsettled(ctx, true)
			protectOrdinaryUnknown(ctx, err)
		}
	}()
	if err = s.readFanoutDeliveryMarkers(ctx); err != nil {
		completed = true
		if err == ErrFanoutDeliveryVerification {
			err = ErrFanoutReassignmentVerification
		}
		return result, err
	}
	started := time.Now()
	var target FanoutReassignmentTargetDescription
	var targetErr error
	if request.description.Target.NodeIdentity == "" {
		target, targetErr = s.verifyFanoutReassignmentWait(ctx, request)
	} else {
		target, targetErr = s.verifyFanoutReassignmentTarget(ctx, request)
	}
	if targetErr != nil {
		completed = true
		return result, targetErr
	}
	cfg := s.description.Config
	deadline, _ := ctx.Deadline()
	usable := min(deadline.Sub(started).Milliseconds(), target.ValidUntil-target.RedisNow-cfg.RenewRTTAllowanceMillis-cfg.ClockDriftAllowanceMillis)
	if usable <= 0 || time.Since(started) >= time.Duration(usable)*time.Millisecond {
		completed = true
		return result, ErrFanoutReassignmentExpired
	}
	keys, args, packetErr := s.fanoutReassignmentPacket(request, target, usable)
	if packetErr != nil {
		completed = true
		return result, packetErr
	}
	rpc, cancel := context.WithDeadline(ctx, started.Add(time.Duration(usable)*time.Millisecond))
	defer cancel()
	if err := layoutCallContext(rpc); err != nil {
		completed = true
		return result, err
	}
	if fanoutControlContextClosed(ctx) {
		completed = true
		return result, ErrFanoutReassignmentClosed
	}
	// registry 的观察只提供有限时间证据；新代次由原桶在实际撤旧之前复验并只提交一次。
	sent = true
	script := reassignFanoutShardScript
	if request.readyObservation != nil {
		script = reassignReadyFanoutShardScript
		if request.description.Observed.AssignmentEpoch > 0 {
			script = reassignCurrentReadyFanoutShardScript
		}
	} else if request.receiptObservation != nil {
		script = reassignReceiptFanoutShardScript
		if request.description.Observed.AssignmentEpoch > 0 {
			script = reassignCurrentReceiptFanoutShardScript
		}
	}
	raw, commandErr := s.layout.source.client.Eval(rpc, script, keys, args...).Result()
	if commandErr != nil {
		err = ErrFanoutReassignmentUnknown
	} else {
		result, err = parseFanoutReassignmentReply(raw, request, target, cfg.ClockDriftAllowanceMillis, usable)
	}
	completed = true
	return result, err
}

// fanoutReassignmentPacket 业务作用：将当前目标与原物理分片和固定同桶定位绑定，封闭写入坐标及共同整数预算。
// 参数说明：
// - request：同一运行实例冻结的原等待分片和拟用目标。
// - target：本次原 registry 实际确认的目标、心跳与有效期。
// - budget：从本次目标复验开始允许消耗的毫秒数。
// 返回：同槽固定键与有界控制参数；目标或来源矛盾时拒绝，不发 Redis 命令。
func (s *runtimeProfileState) fanoutReassignmentPacket(request *FanoutReassignmentRequest, target FanoutReassignmentTargetDescription, budget int64) ([]string, []any, error) {
	plan, root, previous := request.description, request.root, request.description.Observed
	if target.Member.NodeIdentity != plan.Target.NodeIdentity || target.Member.StartupID != plan.Target.StartupID ||
		target.Member.HeartbeatRevision < plan.Target.HeartbeatRevision || request.bucketObservedAt <= 0 || budget <= 0 {
		return nil, nil, ErrFanoutReassignmentInput
	}
	if request.readyObservation != nil {
		return s.fanoutReadyReassignmentPacket(request, target, budget)
	}
	if request.receiptObservation != nil {
		return s.fanoutReceiptFailurePacket(request, target, budget)
	}
	k := &Keyspace{state: s.layout.keyspace}
	rootKey, rootErr := k.FanoutRoot(root.FanoutID)
	execution, executionErr := k.ExecutionKey(plan.FanoutID, plan.Seq)
	runID, runErr := ShardRunID(plan.FanoutID, plan.Seq)
	codec, codecErr := root.WireCodec.WireName()
	if rootErr != nil || executionErr != nil || runErr != nil || codecErr != nil {
		return nil, nil, ErrFanoutReassignmentInput
	}
	keys := append([]string{rootKey}, plan.Keys[:]...)
	args := make([]any, 0, 35)
	for _, value := range plan.Arguments {
		args = append(args, value)
	}
	args[6] = strconv.FormatInt(target.Member.HeartbeatRevision, 10)
	args = append(args,
		previous.TargetStartupID, strconv.FormatInt(previous.TargetHeartbeatRevision, 10), strconv.FormatInt(int64(previous.AssignmentCount), 10),
		previous.InboxMessageID, strconv.FormatInt(plan.NextAssignmentEpoch, 10), strconv.FormatInt(int64(plan.NextAssignmentCount), 10),
		root.SchedulerQualifier, root.RootRunID, strconv.FormatInt(int64(root.RootAttempt), 10), root.RootJobName,
		strconv.FormatUint(uint64(root.RootScheduleShard), 10), root.WorkerName, strconv.FormatInt(root.ContractRevision, 10), root.SchemaID,
		codec, strconv.FormatInt(int64(root.ShardTotal), 10), execution, strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10), runID,
		strconv.FormatInt(target.RedisNow, 10), strconv.FormatInt(target.ValidUntil, 10), strconv.FormatInt(s.description.Config.ClockDriftAllowanceMillis, 10),
		strconv.FormatInt(budget, 10), strconv.FormatInt(request.bucketObservedAt, 10),
	)
	return keys, args, nil
}

// fanoutReadyReassignmentPacket 业务作用：将当前 Ready 的控制与新节点或候选缺席的登记证据绑定。
// 参数说明：
// - request：由普通唤醒或容量耗尽的 Ready 与兼容快照冻结的改派请求。
// - target：同次登记复验的活跃目标或候选缺席事实。
// - budget：从目标复验开始可用的最大毫秒数。
// 返回：受原 Ready 预算限制的同槽命令，超量或私有来源无效时拒绝。
func (s *runtimeProfileState) fanoutReadyReassignmentPacket(request *FanoutReassignmentRequest, target FanoutReassignmentTargetDescription, budget int64) ([]string, []any, error) {
	keys, args, err := (&fanoutReadyPromoterState{profile: s}).packet(request.readyObservation)
	if err != nil {
		return nil, nil, err
	}
	cfg := s.description.Config
	args = append(args,
		request.description.Arguments[9],
		target.Member.NodeIdentity,
		target.Member.StartupID,
		strconv.FormatInt(target.Member.HeartbeatRevision, 10),
		strconv.FormatInt(int64(cfg.FanoutMaxAssignments), 10),
		strconv.FormatInt(cfg.FanoutCapacityWaitMillis, 10),
		strconv.FormatInt(target.RedisNow, 10),
		strconv.FormatInt(target.ValidUntil, 10),
		strconv.FormatInt(cfg.ClockDriftAllowanceMillis, 10),
		strconv.FormatInt(budget, 10),
	)
	return boundedReassignmentPacket(keys, args, MaxFanoutReadyPromotionRequestBytes)
}

// fanoutReceiptFailurePacket 业务作用：在原回执包上补齐待撤销的当前收件坐标与新登记证据。
// 参数说明：
// - request：本次冻结的回执耗尽意图。
// - target：重新验证的新目标或候选缺席观察。
// - budget：同次真实登记观察允许的最大毫秒跨度。
// 返回：原桶的有界撤旧/分配命令；来源、坐标或请求体超限时拒绝。
func (s *runtimeProfileState) fanoutReceiptFailurePacket(request *FanoutReassignmentRequest, target FanoutReassignmentTargetDescription, budget int64) ([]string, []any, error) {
	keys, args, err := (&fanoutReceiptRetrierState{profile: s}).packet(request.receiptObservation)
	if err != nil {
		return nil, nil, err
	}
	if request.description.Observed.AssignmentEpoch == 0 {
		runID, err := ShardRunID(request.description.FanoutID, request.description.Seq)
		if err != nil {
			return nil, nil, ErrFanoutReassignmentInput
		}
		keys = append(keys, request.description.Keys[4])
		args = append(args, runID)
	}
	cfg := s.description.Config
	args = append(args,
		"FAILURE",
		target.Member.NodeIdentity,
		target.Member.StartupID,
		strconv.FormatInt(target.Member.HeartbeatRevision, 10),
		strconv.FormatInt(int64(cfg.FanoutMaxAssignments), 10),
		strconv.FormatInt(target.RedisNow, 10),
		strconv.FormatInt(target.ValidUntil, 10),
		strconv.FormatInt(cfg.ClockDriftAllowanceMillis, 10),
		strconv.FormatInt(budget, 10),
		strconv.FormatInt(request.description.Observed.TargetHeartbeatRevision, 10),
	)
	return boundedReassignmentPacket(keys, args, MaxFanoutReceiptRetryRequestBytes)
}

// boundedReassignmentPacket 业务作用：在全部候选和截止材料加入后再次封闭桶内命令的字节预算。
// 参数说明：
// - keys：已派生的同槽控制键。
// - args：冻结的有界文本控制。
// - limit：当前动作使用的完整命令字节上限。
// 返回：预算内的原键及参数，超量拒绝且不发命令。
func boundedReassignmentPacket(keys []string, args []any, limit int) ([]string, []any, error) {
	size := 0
	for _, key := range keys {
		size += len(key)
	}
	for _, arg := range args {
		size += len(arg.(string))
	}
	if size > limit {
		return nil, nil, ErrFanoutReassignmentInput
	}
	return keys, args, nil
}

// parseFanoutReassignmentReply 业务作用：仅由原桶的完整响应确认改派，验证代次、原桶时刻与目标可用窗口。
// 参数说明：
// - raw：原桶固定写入脚本的回复。
// - request：原冻结改派请求及旧桶观察。
// - target：本次登记复验的时刻及排他有效截止。
// - drift：冻结运行配置允许的跨槽时钟漂移。
// - budget：从当前登记复验开始的最大毫秒跨度。
// 返回：确切的写成或零写拒绝。发送后未知回复保留 Unknown，不能从候选描述推断写成。
func parseFanoutReassignmentReply(raw any, request *FanoutReassignmentRequest, target FanoutReassignmentTargetDescription, drift, budget int64) (FanoutReassignmentResult, error) {
	var empty FanoutReassignmentResult
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 4 {
		return empty, ErrFanoutReassignmentUnknown
	}
	code, _ := fields[0].(string)
	if len(fields) == 1 {
		switch code {
		case "STALE":
			return empty, ErrFanoutReassignmentStale
		case "EXPIRED":
			return empty, ErrFanoutReassignmentExpired
		case "RECORD":
			return empty, ErrFanoutReassignmentRecord
		case "CLOCK_MISMATCH":
			return empty, ErrFanoutSnapshotClock
		}
		if request.readyObservation != nil || request.receiptObservation != nil {
			switch code {
			case "STALE_ASSIGNMENT", "STALE_OBSERVATION", "ROOT_CLOSED":
				return empty, ErrFanoutReassignmentStale
			case "CAPACITY_ROUTE_EXHAUSTED":
				return empty, ErrFanoutReassignmentCapacityExhausted
			case "DEADLINE_EXPIRED", "RETENTION_LIMIT":
				return empty, ErrFanoutReassignmentExpired
			case "LIMIT", "IDENTITY_MISMATCH", "STORAGE_MISMATCH", "FENCING_REGRESSION", "INTENT_MISMATCH", "INCOMPLETE":
				return empty, ErrFanoutReassignmentRecord
			}
		}
	}
	waiting := code == "WAITING"
	if len(fields) != 4 || (code != "OK" && !waiting) {
		return empty, ErrFanoutReassignmentUnknown
	}
	d := request.description
	expectedEpoch, expectedCount := d.NextAssignmentEpoch, d.NextAssignmentCount
	if waiting {
		mode := d.Arguments[9]
		if (request.readyObservation == nil && request.receiptObservation == nil) ||
			(mode != "CAPACITY_TARGET_LOST" && mode != "FAILURE") ||
			(d.Target.NodeIdentity != "" && d.Observed.AssignmentCount < request.profile.description.Config.FanoutMaxAssignments) {
			return empty, ErrFanoutReassignmentUnknown
		}
		expectedEpoch, expectedCount = d.Observed.AssignmentEpoch, d.Observed.AssignmentCount
	} else if d.Target.NodeIdentity == "" {
		return empty, ErrFanoutReassignmentUnknown
	}
	epoch, epochErr := fanoutDueNumber(fields[1])
	count, countErr := fanoutDueNumber(fields[2])
	now, nowErr := fanoutDueNumber(fields[3])
	if epochErr != nil || countErr != nil || nowErr != nil || epoch != expectedEpoch ||
		count != int64(expectedCount) || now < request.bucketObservedAt ||
		now-target.RedisNow < -drift || now-target.RedisNow > budget+drift || now >= target.ValidUntil-drift {
		return empty, ErrFanoutReassignmentUnknown
	}
	return FanoutReassignmentResult{
		AssignmentEpoch:    epoch,
		AssignmentCount:    int32(count),
		RedisNow:           now,
		AwaitingCapability: waiting,
	}, nil
}
