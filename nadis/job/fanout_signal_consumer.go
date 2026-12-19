package job

import (
	"context"
	_ "embed"
	"strconv"
	"time"
)

//go:embed lua/read_fanout_signal_worker.lua
var readFanoutSignalWorkerScript string

type fanoutSignalAdmission struct {
	session  *fanoutSubscriptionState
	signal   FanoutSignalDescription
	locator  *fanoutNotificationState
	deadline time.Time
	fromLoop bool
}

// ProcessSignal 业务作用：从真实当前订阅信号有界寻找本地Worker，再交接原通知接收与受管业务流程。
// 参数说明：
// - ctx：存活的业务取消与可选总期限，寻址另受30秒及捕获旧节点窗口约束。
// - signal：同原profile、节点和启动的真实notify信号；调用期间不得并发替换wrapper，receipt不能进入此入口。
// 返回：原消费者的部分或完整事实；陈旧记录或未绑定Worker正常跳过，寻址只读失败不产生任务Unknown。代次在通知实际准入时复验，已受理业务仍由原登记与任务租约监督。
func (c *FanoutNotificationConsumer) ProcessSignal(ctx context.Context, signal *FanoutSignal) (*FanoutNotificationResult, error) {
	return c.processSignalUntil(ctx, signal, time.Time{})
}

// processSignalUntil 业务作用：对真实通知进行当前寻址，可用旧处理窗口约束同一提示的后续观察。
// 参数说明：
// - ctx：原节点工作上下文和协作取消。
// - signal：当前待处理的真实通知。
// - until：同一提示的旧节点窗口截止。显式 ProcessSignal 传零值，由本次调用捕获。
// 返回：确定接收、等待或业务结果。信号循环的提示在只读寻址时耗尽原窗口，返回资格拒绝及原截止供 Worker 丢弃。
func (c *FanoutNotificationConsumer) processSignalUntil(ctx context.Context, signal *FanoutSignal, until time.Time) (result *FanoutNotificationResult, err error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutNotificationConsumer
	}
	if ctx == nil || ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	s := c.state
	admission, err := s.prepareSignal(signal)
	if err != nil {
		return nil, err
	}
	admission.deadline = until
	admission.fromLoop = !until.IsZero()
	s.beginControl()
	defer s.endControl()
	resolving, sourceHeld := false, false
	defer func() {
		if resolving {
			s.releaseSignalResolution()
		}
	}()
	defer func() {
		if sourceHeld {
			<-s.catalog.profile.layout.source.slots
		}
	}()
	returned, delegated := false, false
	defer func() {
		if recover() != nil || !returned {
			err = ErrFanoutNotificationVerification
		}
		// 寻址不授持久写权，读失败只报告固定结局；Source和控制保留至诊断真实退出。
		if !delegated {
			s.observeNotification(result, err)
		}
	}()
	if err = s.reserveSignalResolution(admission); err != nil {
		returned = true
		return nil, err
	}
	resolving = true
	rpc, cancel := context.WithDeadline(ctx, minSignalDeadline(admission.deadline))
	defer cancel()
	var worker string
	source := s.catalog.profile.layout.source
	if err = layoutCallContext(rpc); err == nil {
		select {
		case source.slots <- struct{}{}:
			sourceHeld = true
		default:
			returned = true
			return nil, ErrSourceBusy
		}
		worker, err = s.readSignalWorker(rpc, admission.locator)
	}
	switch {
	case ctx.Err() != nil && (err == nil || err == ErrLayoutContext):
		err = ErrLayoutContext
	case admission.fromLoop:
		err = fanoutSignalReadError(ctx, rpc, admission.deadline, err)
		if err == ErrFanoutHandlerAuthority {
			// 寻址尚未取得持久写权。把实际截止交回 Worker，禁止借新心跳重试。
			returned = true
			return &FanoutNotificationResult{
				description: FanoutNotificationResultDescription{Code: "skipped"},
				deadline:    admission.deadline,
			}, err
		}
	case err == nil && !time.Now().Before(admission.deadline):
		err = ErrFanoutHandlerAuthority
	}
	if err != nil {
		returned = true
		return nil, err
	}
	_, bound := s.catalog.byWorker[worker]
	if worker == "" || !bound {
		returned = true
		return &FanoutNotificationResult{
			description: FanoutNotificationResultDescription{Code: "skipped"},
		}, nil
	}
	locator := admission.locator.description
	notification, err := (&FanoutHandlerCatalog{state: s.catalog}).ParseNotification(worker, locator.Keys[5], []byte(admission.signal.Payload))
	if err != nil {
		returned = true
		return nil, err
	}
	// Source1必须先结束只读寻址责任再进入仍需Source的原接收/执行流程，父控制继续覆盖整个真实调用。
	<-source.slots
	sourceHeld = false
	s.releaseSignalResolution()
	resolving = false
	delegated = true
	result, err = c.processNotification(ctx, notification, admission)
	returned = true
	return result, err
}

// prepareSignal 业务作用：以原私有会话冻结初投或改派的寻址坐标，阻止外来回执、桶或描述选择本地Handler。
// 参数说明：
// - signal：真实订阅交付的有界信号。
// 返回：只含冻结会话、信号和临时坐标的内部材料；不访问Redis，临时首声明不授Worker选择权。
func (s *fanoutNotificationConsumerState) prepareSignal(signal *FanoutSignal) (*fanoutSignalAdmission, error) {
	if signal == nil || signal.state == nil || signal.state.plan.profile != s.catalog.profile ||
		signal.state.plan.identity.description != s.catalog.registry.identity.description || signal.description.Receipt {
		return nil, ErrFanoutNotification
	}
	if !signal.Current() {
		return nil, ErrFanoutSubscriptionUnavailable
	}
	d := signal.description
	pair, err := (&FanoutSubscriptionPlan{state: signal.state.plan}).Bucket(d.Bucket)
	if err != nil {
		return nil, ErrFanoutNotification
	}
	n, err := (&RuntimeProfile{state: s.catalog.profile}).ParseFanoutNotification(
		&ExecutorDeclaration{state: s.catalog.ordered[0].declaration}, pair.Channels[0], []byte(d.Payload))
	if err != nil || n.state.description.Bucket != d.Bucket {
		return nil, ErrFanoutNotification
	}
	return &fanoutSignalAdmission{
		session: signal.state,
		signal:  d,
		locator: n.state,
	}, nil
}

// reserveSignalResolution 业务作用：捕获当前登记的旧窗口，在寻址IO前限制与已受理通知合计的容量。
// 参数说明：
// - signal：尚未授通知或任务权威的真实信号材料。
// 返回：取得一次Resolving责任时成功；登记不足、关闭、容量满或旧信号拒绝，不延长捕获截止。
func (s *fanoutNotificationConsumerState) reserveSignalResolution(signal *fanoutSignalAdmission) error {
	s.mu.Lock()
	stopped := s.stopped
	s.mu.Unlock()
	if stopped {
		return ErrFanoutNotificationAdmission
	}
	registry := s.catalog.registry
	registry.mu.Lock()
	now := time.Now()
	valid := registry.checkLivenessLocked(now) == nil && !registry.authorityStarted.IsZero() && !registry.active &&
		!registry.registrationUncertain && registry.pendingHeartbeat == nil && registry.confirmedState == "ACTIVE" && len(registry.confirmedFanout) > 0 && registry.fanoutHeartbeatAdmissionLocked()
	remaining := registry.remainingLocked(now)
	registry.mu.Unlock()
	if !valid || remaining <= 0 {
		return ErrFanoutHandlerAuthority
	}
	if s.executor.catalogClosed() || s.catalog.registry.admission.closed() {
		return ErrFanoutNotificationAdmission
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return ErrFanoutNotificationAdmission
	}
	if s.active+s.resolving >= s.capacity {
		return ErrFanoutNotificationCapacity
	}
	signal.session.mu.Lock()
	defer signal.session.mu.Unlock()
	// 未完整确认或旧窗口已过不能占寻址责任，后来心跳不会重新计时本次输入。
	deadline := now.Add(remaining)
	if !signal.deadline.IsZero() && signal.deadline.Before(deadline) {
		deadline = signal.deadline
	}
	if !time.Now().Before(deadline) || !signal.currentLocked() {
		return ErrFanoutSubscriptionUnavailable
	}
	signal.deadline = deadline
	s.resolving++
	return nil
}

// releaseSignalResolution 业务作用：在只读诊断或交接完成后归还本次实际取得的寻址额度。
// 参数说明: 无。
// 返回：减少一次Resolving，不清除任务未决或改变停止状态，控制责任由外层真实调用单独释放。
func (s *fanoutNotificationConsumerState) releaseSignalResolution() {
	s.mu.Lock()
	s.resolving--
	s.mu.Unlock()
}

// currentLocked 业务作用：在会话锁内复验原信号代次及全部旧健康窗口，使通知责任发布与失效互斥。
// 参数说明: 无。
// 返回：仍属于原完整Ready代次时true；调用方必须持session.mu，不访问网络、日志或业务回调。
func (p *fanoutSignalAdmission) currentLocked() bool {
	return p.session.currentGenerationLocked(p.signal.Generation)
}

// minSignalDeadline 业务作用：将只读寻址限制在一次30秒和已捕获节点窗口以内。
// 参数说明：
// - deadline：本次输入捕获的旧节点截止，后续心跳不得替换。
// 返回：更早的本地单调截止，不设置或延长持久租约。
func minSignalDeadline(deadline time.Time) time.Time {
	maximum := time.Now().Add(MaxLayoutCallTimeout)
	if deadline.Before(maximum) {
		return deadline
	}
	return maximum
}

// readSignalWorker 业务作用：只从精确原shard的有界控制字段寻找Worker，避免为本地路由读取任务正文。
// 参数说明：
// - ctx：原节点旧窗口内的有界只读期限，Source由调用方持有。
// - locator：复用原信封协议取得的同桶稳定坐标，临时声明不作为业务绑定。
// 返回：规范 Worker 或已前进空值；本次上下文到期为 ErrLayoutContext，独立来源或回执错误保留只读核验错误，不产生写入未决。
func (s *fanoutNotificationConsumerState) readSignalWorker(ctx context.Context, locator *fanoutNotificationState) (string, error) {
	p := s.catalog.profile
	if err := p.readFanoutDeliveryMarkers(ctx); err != nil {
		return "", err
	}
	// 两份标记已确认后仍要复验原窗口，避免提示到期后继续消耗当前来源。
	if err := layoutCallContext(ctx); err != nil {
		return "", err
	}
	d := locator.description
	raw, read, err := p.layout.source.evalFanoutRead(ctx, readFanoutSignalWorkerScript, []string{d.Keys[1]},
		d.Receiver.Qualifier,
		strconv.FormatInt(int64(p.layout.description.ProtocolVersion), 10),
		d.FanoutID,
		strconv.FormatInt(d.Seq, 10),
		d.ExecutionKey,
		d.Receiver.Identity.NodeIdentity,
		d.Receiver.Identity.StartupID,
		strconv.FormatInt(d.AssignmentEpoch, 10),
		d.MessageID,
	)
	if err := p.layout.source.fanoutReadError(ctx, read, err, ErrFanoutNotificationVerification); err != nil {
		return "", err
	}
	fields, ok := raw.([]any)
	if !ok || len(fields) < 1 || len(fields) > 2 {
		return "", ErrFanoutNotificationVerification
	}
	code, ok := fields[0].(string)
	if !ok {
		return "", ErrFanoutNotificationVerification
	}
	if code == "STALE" && len(fields) == 1 {
		return "", nil
	}
	if code != "OK" || len(fields) != 2 {
		return "", ErrFanoutNotificationVerification
	}
	worker, ok := fields[1].(string)
	if !ok || len(worker) > MaxNameBytes {
		return "", ErrFanoutNotificationVerification
	}
	canonical, err := NormalizeName(worker)
	if err != nil || worker != canonical {
		return "", ErrFanoutNotificationVerification
	}
	return worker, nil
}
