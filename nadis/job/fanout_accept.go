package job

import (
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"nasa/nalog"
)

var (
	ErrFanoutAcceptRequestBinding = errors.New("nadis/job: fanout accept binding rejected")
	ErrFanoutAcceptClosed         = errors.New("nadis/job: fanout accept admission closed")
	ErrFanoutAcceptVerification   = errors.New("nadis/job: fanout accept verification unavailable")
	ErrFanoutAcceptExpired        = errors.New("nadis/job: fanout accept authority window expired")
	ErrFanoutAcceptRejected       = errors.New("nadis/job: fanout accept refused")
	ErrFanoutAcceptUnknown        = errors.New("nadis/job: fanout accept outcome unknown")
)

//go:embed lua/accept_fanout_shard.lua
var acceptFanoutShardScript string

//go:embed lua/accept_reassigned_fanout_shard.lua
var acceptReassignedFanoutFragment string

var acceptReassignedFanoutShardScript = strings.Replace(acceptFanoutShardScript, "-- REASSIGNED_RECEIPT",
	verifyPendingFanoutReassignmentScript+"\n"+acceptReassignedFanoutFragment, 1)

type fanoutAcceptControl struct {
	mu        sync.Mutex
	stopped   bool
	active    int
	unsettled map[fanoutAcceptPendingKey]FanoutAcceptPendingDescription
	events    [32]nalog.EventGate
}

type fanoutAcceptPendingKey struct {
	fanoutID string
	seq      int64
	epoch    int64
	message  string
}

type FanoutAcceptPendingDescription struct {
	FanoutID            string
	Seq                 int64
	AssignmentEpoch     int64
	MessageID           string
	WorkerName          string
	RequestIntentDigest string
}

type FanoutAcceptStatus struct {
	Accepting bool
	Active    int
	Unsettled int
}

type FanoutAcceptResultDescription struct {
	Code                string
	RedisNow            int64
	ReceivedAt          int64
	StartVisibleAt      int64
	RequestIntentDigest string
}

type FanoutAcceptResult struct {
	request     *fanoutAcceptRequestState
	description FanoutAcceptResultDescription
}

// Accept 业务作用：沿精确本地Handler绑定，在同次当前根、目标、快照、参数和消息门禁后持久确认接收，不把通知当成执行权。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原总预算，Source覆盖全部I/O、解释、defer和日志真实退出。
// - request：本catalog精确原声明的真实接收请求，调用期间不得并发替换wrapper。
// 返回：完整 OK 或严格只读 ADOPTED 及原接收时刻。原提示到期、准入关闭或连接池等待超时均可确定未写入；可能已发送的异常保留 Unknown 并保护节点。接收不授予业务执行权。
func (c *FanoutHandlerCatalog) Accept(ctx context.Context, request *FanoutAcceptRequest) (result *FanoutAcceptResult, err error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutHandlerCatalog
	}
	c = &FanoutHandlerCatalog{
		state: c.state,
	}
	if _, bindErr := c.ResolveRequest(request); bindErr != nil {
		return nil, ErrFanoutAcceptRequestBinding
	}
	r := request.state
	reassigned := r.description.Notification.AssignmentEpoch > 0
	// 首次分配可保留真实回执重发历史；新代次沿当前持久收件窗口独立复验。
	if r.description.ReceiptRetryCount < 0 || r.description.ReadyWakeupCount != 0 ||
		!reassigned && r.description.AssignmentCount != 1 {
		return nil, ErrFanoutAcceptRequestBinding
	}
	s := c.state.profile
	if err := layoutCallContext(ctx); err != nil {
		return nil, fanoutSignalPreflightError(ctx, err)
	}
	_, fromSignalLoop := ctx.Value(fanoutSignalWindowKey{}).(fanoutSignalWindow)
	plan, planErr := s.fanoutSnapshotPlan(&ExecutorDeclaration{
		state: r.notification.receiver,
	}, r.description.WireCodec)
	if planErr != nil {
		return nil, ErrFanoutAcceptRequestBinding
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		c.state.observeFanoutAccept(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	control := &c.state.accept
	control.mu.Lock()
	if control.stopped || c.state.registry.admission.closed() {
		control.mu.Unlock()
		c.state.observeFanoutAccept(nil, ErrFanoutAcceptClosed)
		return nil, ErrFanoutAcceptClosed
	}
	control.active++
	control.mu.Unlock()
	defer func() {
		control.mu.Lock()
		control.active--
		control.mu.Unlock()
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutAcceptVerification
			if sent {
				err = ErrFanoutAcceptUnknown
			}
		}
		if sent && err == ErrFanoutAcceptUnknown {
			control.mu.Lock()
			// 分片可能已进入RECEIVED或留下索引半态，先永久关准入和留账，再允许任何日志阻塞。
			control.stopped = true
			if control.unsettled == nil {
				control.unsettled = make(map[fanoutAcceptPendingKey]FanoutAcceptPendingDescription)
			}
			n := r.description.Notification
			key := fanoutAcceptPendingKey{
				fanoutID: n.FanoutID,
				seq:      n.Seq,
				epoch:    n.AssignmentEpoch,
				message:  n.MessageID,
			}
			if _, exists := control.unsettled[key]; !exists {
				control.unsettled[key] = FanoutAcceptPendingDescription{
					FanoutID:            n.FanoutID,
					Seq:                 n.Seq,
					AssignmentEpoch:     n.AssignmentEpoch,
					MessageID:           n.MessageID,
					WorkerName:          n.Receiver.WorkerName,
					RequestIntentDigest: r.description.IntentDigest,
				}
			}
			control.mu.Unlock()
			protectOrdinaryUnknown(ctx, err)
		}
		c.state.observeFanoutAccept(result, err)
	}()
	started := time.Now()
	deadline, _ := ctx.Deadline()
	budget := deadline.Sub(started).Milliseconds()
	if err = s.readFanoutDeliveryMarkers(ctx); err != nil {
		completed = true
		return nil, fanoutSignalPreflightError(ctx, err)
	}
	proof, readErr := s.readFanoutDeliveryRootProof(ctx, r, true)
	if readErr != nil || proof == nil {
		completed = true
		if readErr == ErrLayoutContext {
			return nil, fanoutSignalPreflightError(ctx, readErr)
		}
		return nil, ErrFanoutAcceptVerification
	}
	root, rootErr := s.verifyFanoutAcceptOrdinary(ctx, r, proof)
	if rootErr != nil {
		completed = true
		// 只接受普通根明确给出的到期证据，损坏的根记录与读取故障仍交给监督。
		if fromSignalLoop && rootErr == ErrFanoutAcceptRootRejected && root.description.Root.Code == FanoutRootWaitingDeadlineExpired {
			return nil, ErrFanoutAcceptExpired
		}
		return nil, fanoutSignalPreflightError(ctx, rootErr)
	}
	target, targetErr := s.verifyFanoutAcceptTarget(ctx, r, plan)
	if targetErr != nil {
		completed = true
		return nil, fanoutSignalPreflightError(ctx, targetErr)
	}
	material, materialErr := s.readFanoutCurrentMaterial(ctx, r, plan, false, proof.native)
	if materialErr != nil {
		completed = true
		return nil, fanoutSignalPreflightError(ctx, materialErr)
	}
	if err = s.bindFanoutAcceptRootMaterial(r, proof, material); err != nil {
		completed = true
		return nil, err
	}
	usable := min(root.description.Root.WaitDeadlineAt-root.description.Root.RedisNow,
		target.description.ValidUntil-target.description.RedisNow) - s.description.Config.RenewRTTAllowanceMillis - s.description.Config.ClockDriftAllowanceMillis
	keys, args, packetErr := s.fanoutAcceptPacket(r, proof, root, target, material, budget)
	if packetErr != nil {
		completed = true
		return nil, packetErr
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, fanoutSignalPreflightError(ctx, err)
	}
	if usable <= 0 || time.Since(started) >= time.Duration(usable)*time.Millisecond {
		completed = true
		return nil, ErrFanoutAcceptExpired
	}
	rpc, cancel := context.WithDeadline(ctx, started.Add(time.Duration(usable)*time.Millisecond))
	defer cancel()
	if err = layoutCallContext(rpc); err != nil {
		completed = true
		return nil, fanoutFiniteWriteRefusal(ctx, err, ErrFanoutAcceptExpired)
	}
	// 通知按原接收窗口复验，再由 Raw 共同门禁检查实际写入期限。目标证据可提前收紧写入期限，不能据此把旧提示的本地等待变成来源故障。
	notificationCall, admissionErr := prepareFanoutNotificationWrite(ctx, "accept", r.description.IntentDigest)
	if admissionErr != nil {
		completed = true
		if admissionErr == ErrFanoutNotificationAdmission {
			return nil, ErrFanoutAcceptClosed
		}
		return nil, admissionErr
	}
	control.mu.Lock()
	closed := control.stopped || c.state.registry.admission.closed()
	control.mu.Unlock()
	// 关闭发生在发送授权之前时必须拒绝；已经取得授权的命令保留真实退出和未知责任。
	if closed {
		completed = true
		return nil, ErrFanoutAcceptClosed
	}
	script := acceptFanoutShardScript
	if reassigned {
		script = acceptReassignedFanoutShardScript
	}
	script, keys, args = nativeClaimPacket(script, keys, args, proof.native)
	// 最后的通知登记与期限复验共用同一临界区，从该点到进入客户端不再等待其他门禁。
	if err = recordFanoutNotificationSend(rpc, notificationCall, "accept"); err != nil {
		completed = true
		if err == ErrFanoutNotificationAdmission {
			return nil, ErrFanoutAcceptClosed
		}
		return nil, fanoutFiniteWriteRefusal(ctx, err, ErrFanoutAcceptExpired)
	}
	sent = true
	write := fanoutWriteAttempt{
		ctx:     rpc,
		managed: fromSignalLoop,
	}
	raw, writeErr := write.eval(s.layout.source.client, script, keys, args)
	switch refusal := write.refusal(writeErr); {
	case refusal != nil:
		// 命令尚未编码 EVAL 动词，原接收未执行，可以撤下本次发送登记。
		sent = false
		clearUnsentFanoutNotification(notificationCall, "accept")
		err = fanoutFiniteWriteRefusal(ctx, refusal, ErrFanoutAcceptExpired)
	case writeErr == nil:
		result, err = parseFanoutAcceptReply(raw, r, material, root, target, budget)
	default:
		err = ErrFanoutAcceptUnknown
	}
	completed = true
	return result, err
}

// fanoutFiniteWriteRefusal 业务作用：将接收或领取证明的有效期与原通知调用和节点期限分别裁决，单个过期根不影响其它任务的准入。
// 参数说明：
// - ctx：收紧写入证明之前的原通知或显式调用上下文。
// - err：最终写入门禁尚未发出命令时给出的错误。
// - expired：证明窗口先耗尽时与当前操作对应的固定拒绝。
// 返回：受管通知仍有效且写入证明先到期时返回 expired；关闭、取消及独立调用期限保留原分类。
func fanoutFiniteWriteRefusal(ctx context.Context, err, expired error) error {
	if err == ErrLayoutContext {
		_, fromSignalLoop := ctx.Value(fanoutSignalWindowKey{}).(fanoutSignalWindow)
		if fromSignalLoop && layoutCallContext(ctx) == nil {
			return expired
		}
	}
	return fanoutSignalPreflightError(ctx, err)
}

// StopAccepting 业务作用：永久关闭本catalog的新持久接收、分片领取与容量延后，保留已授权I/O及各域独立未决责任。
// 参数说明: 无。
// 返回：本地关闭先于INFO诊断生效；不取消或假定在途命令已退出，不注销能力、清除旧Unknown或停止已经取得的业务执行权。
func (c *FanoutHandlerCatalog) StopAccepting() error {
	if c == nil || c.state == nil {
		return ErrFanoutHandlerCatalog
	}
	s := &c.state.accept
	s.mu.Lock()
	changed := !s.stopped
	s.stopped = true
	s.mu.Unlock()
	if changed {
		jobLogger.Info("RedisJob fanout accept admission closed",
			"source_id", c.state.profile.layout.source.id,
			"layout_id", c.state.profile.layout.id,
			"operation", "fanout_accept_stop",
		)
	}
	return nil
}

// AcceptStatus 业务作用：区分本地接收准入、真实在途与持久未决，不把等待超时当作已经退出。
// 参数说明: 无。
// 返回：同锁一致的独立值；空catalog拒绝，任何成功观察、采用或元数据注销都不自动清除Unsettled。
func (c *FanoutHandlerCatalog) AcceptStatus() (FanoutAcceptStatus, error) {
	if c == nil || c.state == nil {
		return FanoutAcceptStatus{}, ErrFanoutHandlerCatalog
	}
	s := &c.state.accept
	s.mu.Lock()
	defer s.mu.Unlock()
	return FanoutAcceptStatus{
		Accepting: !s.stopped && !c.state.registry.admission.closed(),
		Active:    s.active,
		Unsettled: len(s.unsettled),
	}, nil
}

// AcceptPending 业务作用：显式交付未知接收的稳定待核对身份，调用方可以定位原assignment而无需从日志恢复材料。
// 参数说明: 无。
// 返回：按批次、序号、代次和消息排序的独立值切片；空catalog拒绝。相同原assignment仅保留一项，不保存参数正文，不清账、重开准入或发起重放。
func (c *FanoutHandlerCatalog) AcceptPending() ([]FanoutAcceptPendingDescription, error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutHandlerCatalog
	}
	s := &c.state.accept
	s.mu.Lock()
	result := make([]FanoutAcceptPendingDescription, 0, len(s.unsettled))
	for _, pending := range s.unsettled {
		result = append(result, pending)
	}
	s.mu.Unlock()
	sort.Slice(result, func(left, right int) bool {
		a, b := result[left], result[right]
		if a.FanoutID != b.FanoutID {
			return a.FanoutID < b.FanoutID
		}
		if a.Seq != b.Seq {
			return a.Seq < b.Seq
		}
		if a.AssignmentEpoch != b.AssignmentEpoch {
			return a.AssignmentEpoch < b.AssignmentEpoch
		}
		return a.MessageID < b.MessageID
	})
	return result, nil
}

// parseFanoutAcceptReply 业务作用：仅接受完整规范接收时刻或封闭零写拒绝，异常回复不能伪造接收事实。
// 参数说明：
// - raw：最终桶脚本的一次真实回复，不执行动态对象方法。
// - request：入口冻结的原请求。
// - material：同次当前原分片与快照材料。
// - root：同次普通根完整只读观察。
// - target：同次完整当前目标观察。
// - budget：原总预算毫秒，不重新计时。
// 返回：完整不可变事实或确定拒绝；未知、矛盾或半回执统一Unknown，已收到的完整事实不因调用方取消而丢弃。
func parseFanoutAcceptReply(raw any, request *fanoutAcceptRequestState, material *fanoutAcceptMaterial, root *FanoutAcceptRootVerification, target *FanoutAcceptTargetVerification, budget int64) (*FanoutAcceptResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return nil, ErrFanoutAcceptUnknown
	}
	code, ok := fields[0].(string)
	if !ok {
		return nil, ErrFanoutAcceptUnknown
	}
	if code != "OK" && code != "ADOPTED" {
		if len(fields) != 1 {
			return nil, ErrFanoutAcceptUnknown
		}
		switch code {
		case "STATE_MISMATCH", "IDENTITY_MISMATCH", "STORAGE_MISMATCH", "CLOCK_MISMATCH", "DEADLINE_EXPIRED", "INTENT_MISMATCH", "INCOMPLETE", "CONTRACT_MISMATCH", "LIMIT", "RETENTION_LIMIT":
			return &FanoutAcceptResult{
				description: FanoutAcceptResultDescription{
					Code: code,
				},
			}, ErrFanoutAcceptRejected
		}
		return nil, ErrFanoutAcceptUnknown
	}
	if len(fields) != 4 {
		return nil, ErrFanoutAcceptUnknown
	}
	var values [3]int64
	for i := range values {
		text, ok := fields[i+1].(string)
		if !ok || len(text) == 0 || len(text) > 16 {
			return nil, ErrFanoutAcceptUnknown
		}
		value, err := runRecordInteger(text)
		if err != nil || value <= 0 || strconv.FormatInt(value, 10) != text {
			return nil, ErrFanoutAcceptUnknown
		}
		values[i] = value
	}
	now, at, visible := values[0], values[1], values[2]
	config := request.notification.config
	if at > now || at > MaxPersistentInteger-config.MinScanIntervalMillis || visible != at+config.MinScanIntervalMillis ||
		now >= root.description.Root.WaitDeadlineAt || now >= target.description.ValidUntil ||
		now < root.description.Root.RedisNow-config.ClockDriftAllowanceMillis || now-root.description.Root.RedisNow > budget+config.ClockDriftAllowanceMillis ||
		now < target.description.RedisNow-config.ClockDriftAllowanceMillis || now-target.description.RedisNow > budget+config.ClockDriftAllowanceMillis ||
		(code == "OK" && (material.record.description.State != StateAwaitingReceipt || at != now)) ||
		(code == "ADOPTED" && (material.record.description.State != StateReceived || at != material.receivedAt || visible != material.record.description.StartVisibleAt)) {
		return nil, ErrFanoutAcceptUnknown
	}
	return &FanoutAcceptResult{
		request: request,
		description: FanoutAcceptResultDescription{
			Code:                code,
			RedisNow:            now,
			ReceivedAt:          at,
			StartVisibleAt:      visible,
			RequestIntentDigest: request.description.IntentDigest,
		},
	}, nil
}

// Description 业务作用：显式交付本次已确认接收事实，不把RECEIVED解释为业务已开始或完成。
// 参数说明: 无。
// 返回：独立值；确定拒绝仅含Code，空句柄拒绝，不授予续租或Handler执行权。
func (r *FanoutAcceptResult) Description() (FanoutAcceptResultDescription, error) {
	if r == nil || r.description.Code == "" {
		return FanoutAcceptResultDescription{}, ErrFanoutAcceptVerification
	}
	return r.description, nil
}

// String 业务作用：默认格式化保持原分片、参数及接收身份私有。
// 参数说明: 无。
// 返回：固定接收类别摘要。
func (r FanoutAcceptResult) String() string {
	return "job.FanoutAcceptResult"
}

// GoString 业务作用：详细格式化仍不展开原接收材料。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r FanoutAcceptResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式展开接收者、原消息或参数摘要。
// 参数说明: 无。
// 返回：固定类别字符串，不执行持久操作。
func (r FanoutAcceptResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
