package job

import (
	"context"
	_ "embed"
	"errors"
	"strings"
	"time"
)

var (
	ErrFanoutStartRequestBinding = errors.New("nadis/job: fanout start binding rejected")
	ErrFanoutStartClosed         = errors.New("nadis/job: fanout start admission closed")
	ErrFanoutStartVerification   = errors.New("nadis/job: fanout start verification unavailable")
	ErrFanoutStartExpired        = errors.New("nadis/job: fanout start authority window expired")
	ErrFanoutStartRejected       = errors.New("nadis/job: fanout start refused")
	ErrFanoutStartUnknown        = errors.New("nadis/job: fanout start outcome unknown")
)

//go:embed lua/start_fanout_shard.lua
var startFanoutShardPrefix string

//go:embed lua/start_reassigned_fanout_shard.lua
var startReassignedFanoutFragment string

var claimReassignedFanoutScript = strings.Replace(acceptFanoutShardScript, "-- REASSIGNED_RECEIPT",
	verifyPendingFanoutReassignmentScript+"\n"+startReassignedFanoutFragment, 1)
var startFanoutShardScript = startFanoutShardPrefix + "\n" + acceptFanoutShardScript + "\nend\nreturn currentClaim()\n"
var startReassignedFanoutShardScript = startFanoutShardPrefix + "\n" + claimReassignedFanoutScript + "\nend\nreturn currentClaim()\n"

// Start 业务作用：在本地精确函数绑定和同次当前根、目标、原材料与消息门禁后领取初次或重试分片或确认同owner原租约，不自动执行业务。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原总预算，Source和Active覆盖全部I/O、parse、defer及日志实际退出。
// - request：本catalog原FANOUT_ONLY声明及真实接收链形成的原九键二十三参数，不可从公开描述恢复。
// 返回：完整STARTED或保持原lease的ADOPTED；尚未可见、过期或其它确定拒绝不写业务事实。发送后异常为Unknown，先关接收与领取准入、保存独立未决并传播原Node保护。只ACK自己的固定组且保共享消息，不分配业务permit、运行Handler、自动续租、重发或清除旧未知。
func (c *FanoutHandlerCatalog) Start(ctx context.Context, request *FanoutStartRequest) (*FanoutStartResult, error) {
	return c.start(ctx, request, fanoutPersistentClaim)
}

// start 业务作用：在同一次桶裁决中区分持久领取回执与本地执行窗口，防止历史采用额外授予执行权。
// 参数说明：
// - ctx：涵盖前置观察、同槽操作与本地交付的原调用预算。
// - request：绑定当前执行器与原分片的领取材料。
// - purpose：本次只请求持久领取结果，或还要为新本地持有者建立执行窗口。
// 返回：已确认的持久结果或确定拒绝；已发送的命令未获可信回执时保存原未决责任。
func (c *FanoutHandlerCatalog) start(ctx context.Context, request *FanoutStartRequest, purpose fanoutClaimPurpose) (result *FanoutStartResult, err error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutHandlerCatalog
	}
	c = &FanoutHandlerCatalog{
		state: c.state,
	}
	if _, bindErr := c.ResolveStartRequest(request); bindErr != nil {
		return nil, ErrFanoutStartRequestBinding
	}
	startRequest := request.state
	r := startRequest.accept
	reassigned := r.description.Notification.AssignmentEpoch > 0
	// 改派后的 Ready 唤醒沿当前代次接收历史复验，只有已接收入口能携带已观察到的唤醒计数。
	if (!reassigned && r.description.AssignmentCount != 1) || r.description.ReceiptRetryCount < 0 ||
		!startRequest.receivedOrigin && r.description.ReadyWakeupCount != 0 {
		return nil, ErrFanoutStartRequestBinding
	}
	s := c.state.profile
	if err := layoutCallContext(ctx); err != nil {
		return nil, fanoutSignalPreflightError(ctx, err)
	}
	plan, planErr := s.fanoutSnapshotPlan(&ExecutorDeclaration{
		state: r.notification.receiver,
	}, r.description.WireCodec)
	if planErr != nil {
		return nil, ErrFanoutStartRequestBinding
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		c.state.observeFanoutStart(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	common := &c.state.accept
	control := &c.state.start
	common.mu.Lock()
	control.mu.Lock()
	if common.stopped || control.stopped || c.state.registry.admission.closed() {
		control.mu.Unlock()
		common.mu.Unlock()
		c.state.observeFanoutStart(nil, ErrFanoutStartClosed)
		return nil, ErrFanoutStartClosed
	}
	control.active++
	control.mu.Unlock()
	common.mu.Unlock()
	defer func() {
		control.mu.Lock()
		control.active--
		control.mu.Unlock()
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutStartVerification
			if sent {
				err = ErrFanoutStartUnknown
			}
		}
		if sent && err == ErrFanoutStartUnknown {
			common.mu.Lock()
			control.mu.Lock()
			common.stopped = true
			// 领取可能已留下group、fence或执行索引，先共同关准入并独立留账，再允许任何日志阻塞。
			control.stopped = true
			if control.unsettled == nil {
				control.unsettled = make(map[fanoutAcceptPendingKey]FanoutStartPendingDescription)
			}
			n := r.description.Notification
			key := fanoutAcceptPendingKey{
				fanoutID: n.FanoutID,
				seq:      n.Seq,
				epoch:    n.AssignmentEpoch,
				message:  n.MessageID,
			}
			if _, exists := control.unsettled[key]; !exists {
				control.unsettled[key] = FanoutStartPendingDescription{
					FanoutID:            n.FanoutID,
					Seq:                 n.Seq,
					AssignmentEpoch:     n.AssignmentEpoch,
					MessageID:           n.MessageID,
					WorkerName:          n.Receiver.WorkerName,
					RequestIntentDigest: startRequest.description.IntentDigest,
				}
			}
			control.mu.Unlock()
			common.mu.Unlock()
			protectFanoutHandlerUnsettled(ctx, true)
			protectOrdinaryUnknown(ctx, err)
		}
		// 领取事实先于诊断交付受管责任，输出异常不能丢失已经授予的token或伪造确定拒绝。
		observeFanoutHandlerStartResult(ctx, result)
		c.state.observeFanoutStart(result, err)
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
		return nil, ErrFanoutStartVerification
	}
	root, rootErr := s.verifyFanoutAcceptOrdinary(ctx, r, proof)
	if rootErr != nil {
		completed = true
		// 普通根明确结束等待窗口时，本次受管提示已经没有领取依据。其它根拒绝仍由节点监督处理。
		if _, managed := ctx.Value(fanoutSignalWindowKey{}).(fanoutSignalWindow); managed &&
			rootErr == ErrFanoutAcceptRootRejected && root.description.Root.Code == FanoutRootWaitingDeadlineExpired {
			return nil, ErrFanoutStartExpired
		}
		return nil, fanoutSignalPreflightError(ctx, rootErr)
	}
	target, targetErr := s.verifyFanoutAcceptTarget(ctx, r, plan)
	if targetErr != nil {
		completed = true
		return nil, fanoutSignalPreflightError(ctx, targetErr)
	}
	material, materialErr := s.readFanoutCurrentMaterial(ctx, r, plan, true, proof.native)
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
	keys, args, packetErr := s.fanoutStartPacket(startRequest, proof, root, target, material, budget, purpose)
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
		return nil, ErrFanoutStartExpired
	}
	rpc, cancel := context.WithDeadline(ctx, started.Add(time.Duration(usable)*time.Millisecond))
	defer cancel()
	if err = layoutCallContext(rpc); err != nil {
		completed = true
		return nil, fanoutFiniteWriteRefusal(ctx, err, ErrFanoutStartExpired)
	}
	handlerCall, _ := rpc.Value(fanoutHandlerWorkKey{}).(*fanoutHandlerCall)
	write := fanoutWriteAttempt{
		ctx:     rpc,
		handler: handlerCall,
		managed: handlerCall != nil && handlerCall.fromSignalLoop,
	}
	sendDeadline, _ := rpc.Deadline()
	common.mu.Lock()
	control.mu.Lock()
	closed := common.stopped || control.stopped || c.state.registry.admission.closed()
	if !closed {
		sent = authorizeFanoutHandlerStart(handlerCall, sendDeadline, &write)
	}
	control.mu.Unlock()
	common.mu.Unlock()
	// 关闭发生在发送授权之前时必须拒绝；已经取得授权的命令保留真实退出和未知责任。
	if closed {
		completed = true
		return nil, ErrFanoutStartClosed
	}
	if !sent {
		completed = true
		if err := layoutCallContext(rpc); err != nil {
			return nil, fanoutFiniteWriteRefusal(ctx, err, ErrFanoutStartExpired)
		}
		return nil, ErrFanoutHandlerAuthority
	}
	script := startFanoutShardScript
	if reassigned {
		script = startReassignedFanoutShardScript
	}
	script, keys, args = nativeClaimPacket(script, keys, args, proof.native)
	raw, writeErr := write.eval(s.layout.source.client, script, keys, args)
	switch refusal := write.refusal(writeErr); {
	case refusal != nil:
		// 未开始编码该领取命令，撤下本次持久责任，原分片继续沿用已确认的接收事实。
		sent = false
		if handlerCall != nil {
			handlerCall.claimed = false
		}
		err = fanoutFiniteWriteRefusal(ctx, refusal, ErrFanoutStartExpired)
	case writeErr != nil:
		err = ErrFanoutStartUnknown
	default:
		result, err = parseFanoutStartReply(raw, startRequest, material, root, target, budget)
		if err == nil {
			result.native = proof.native
		}
	}
	completed = true
	return result, err
}
