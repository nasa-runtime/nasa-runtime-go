package job

import (
	"context"
	"time"
)

// Process 业务作用：同步处理一条原定向通知，交接真实接收、持久等待、容量背压及受管业务完成责任。
// 参数说明：
// - ctx：业务取消和可选总期限；各RPC另受30秒及本次捕获节点窗口限制。
// - notification：本catalog精确原声明、私有来源及完整配置解析的通知，调用期间不得并发替换wrapper。
// 返回：保留完整已知接收、等待、延后和子执行事实；WAIT须由宿主按持久ready再次交付，不后台重驱。未知或子业务未收口关闭准入并保留原独立账，真实I/O、defer和日志退出才归还通知容量。
func (c *FanoutNotificationConsumer) Process(ctx context.Context, notification *FanoutNotification) (result *FanoutNotificationResult, err error) {
	return c.processNotification(ctx, notification, nil)
}

// processNotification 业务作用：在同一受管通知流程处理初投与改派定位及实际订阅输入，保持物理片容量和当前持久权威门禁。
// 参数说明：
// - ctx：原业务取消及可选总期限。
// - notification：原catalog精确Worker声明解析的私有通知。
// - signal：实际订阅入口的原代次和旧节点截止；显式Process为空，不凭外部描述授予订阅资格。
// 返回：原处理事实与固定错误，所有实际发送和未决继续归同一消费域。
func (c *FanoutNotificationConsumer) processNotification(ctx context.Context, notification *FanoutNotification, signal *fanoutSignalAdmission) (result *FanoutNotificationResult, err error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutNotificationConsumer
	}
	if ctx == nil || ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	if notification == nil || notification.state == nil {
		return nil, ErrFanoutNotification
	}
	s := c.state
	n := notification.state
	catalog := &FanoutHandlerCatalog{
		state: s.catalog,
	}
	if _, err := catalog.bindNotification(n); err != nil {
		return nil, err
	}
	s.beginControl()
	defer s.endControl()
	call, err := s.reserve(n, signal)
	if err != nil {
		s.observeNotification(nil, err)
		return nil, err
	}
	result = &FanoutNotificationResult{
		description: FanoutNotificationResultDescription{
			Code: "skipped",
		},
		deadline: call.nodeDeadline,
	}
	defer call.end(result, &err)
	err = call.process(ctx, result)
	result.deadline = call.nodeDeadline
	// 底层读取可能在取消后才完整返回；保留已知回执和等待时刻，同时交付调用方已取消的结果。
	if err == nil && ctx.Err() != nil {
		err = ErrLayoutContext
	}
	call.returned = true
	return result, err
}

// reserve 业务作用：在任何Redis操作之前取得通知及Worker容量和物理片责任，业务容量继续由子执行器独立管理。
// 参数说明：
// - notification：已验证精确私有绑定的不可变通知。
// - signal：可选的真实信号准入材料，旧截止及原会话必须在责任发布时仍有效。
// 返回：持有原节点截止和唯一FID/seq责任的调用；关闭、重复、满载或本地登记不足不访问Redis。
func (s *fanoutNotificationConsumerState) reserve(notification *fanoutNotificationState, signal *fanoutSignalAdmission) (*fanoutNotificationCall, error) {
	n := notification.description
	worker := s.catalog.byWorker[n.Receiver.WorkerName]
	deadline, err := s.notificationNodeDeadline(worker)
	if err != nil {
		return nil, err
	}
	s.executor.mu.Lock()
	closed := s.executor.stopped
	s.executor.mu.Unlock()
	if closed || s.executor.catalogClosed() || s.catalog.registry.admission.closed() {
		return nil, ErrFanoutNotificationAdmission
	}
	key := fanoutHandlerRunKey{
		fanoutID: n.FanoutID,
		seq:      n.Seq,
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return nil, ErrFanoutNotificationAdmission
	}
	if signal != nil {
		if signal.deadline.Before(deadline) {
			deadline = signal.deadline
		}
		if !time.Now().Before(deadline) {
			return nil, ErrFanoutHandlerAuthority
		}
		// 与订阅失效使用同一把锁发布责任，读后换代或旧健康窗口耗尽不能跨过接收门禁。
		signal.session.mu.Lock()
		defer signal.session.mu.Unlock()
		if !signal.currentLocked() {
			return nil, ErrFanoutSubscriptionUnavailable
		}
	}
	// 稳定物理片先去重，epoch或token变化不能让旧业务尚未退出时再处理同一分片。
	if _, exists := s.runs[key]; exists {
		return nil, ErrFanoutNotificationDuplicate
	}
	if _, exists := s.pending[key]; exists {
		return nil, ErrFanoutNotificationDuplicate
	}
	if s.active+s.resolving >= s.capacity || s.workers[worker] >= s.workerCapacity {
		return nil, ErrFanoutNotificationCapacity
	}
	call := &fanoutNotificationCall{
		consumer:       s,
		notification:   notification,
		worker:         worker,
		key:            key,
		nodeDeadline:   deadline,
		fromSignalLoop: signal != nil && signal.fromLoop,
		description: FanoutNotificationPendingDescription{
			FanoutID:        n.FanoutID,
			WorkerName:      n.Receiver.WorkerName,
			Seq:             n.Seq,
			AssignmentEpoch: n.AssignmentEpoch,
			MessageID:       n.MessageID,
			Stage:           "read",
		},
	}
	s.runs[key] = call
	s.active++
	s.workers[worker]++
	return call, nil
}

// read 业务作用：按原通知的稳定坐标读取同源投影，不沿返回字段改换来源或分片。
// 参数说明：
// - ctx：原业务协作上下文，读取另受捕获节点窗口约束。
// 返回：原完整类型化投影或只读失败。信号循环中原提示到期时返回资格拒绝，不改变已取得的接收回执。
func (p *fanoutNotificationCall) read(ctx context.Context) (*FanoutShardRecord, error) {
	rpc, cancel := p.rpcContext(ctx, false)
	defer cancel()
	n := p.notification.description
	record, err := (&Layout{
		state: p.consumer.catalog.profile.layout,
	}).ReadFanoutShard(rpc, n.FanoutID, n.Seq)
	if p.fromSignalLoop {
		// 接收前后和容量观察都沿同一个旧窗口，过期投影不能再推进持久动作。
		err = fanoutSignalReadError(ctx, rpc, p.nodeDeadline, err)
	}
	if err != nil {
		return nil, err
	}
	return record, nil
}

// process 业务作用：只在仍相同的定向通知内推进接收、可见等待及受管业务，已经前进的记录不被重新确认。
// 参数说明：
// - ctx：原取消及业务总预算。
// - result：同一调用持续保存的部分已知事实，后续失败不能覆盖原完整回执。
// 返回：固定阶段错误或nil；等待和已前进均保留持久驱动，不自动重试或补做。
func (p *fanoutNotificationCall) process(ctx context.Context, result *FanoutNotificationResult) error {
	s := p.consumer
	catalog := &FanoutHandlerCatalog{
		state: s.catalog,
	}
	if err := p.authorityError(); err != nil {
		return err
	}
	record, err := p.read(ctx)
	if err != nil {
		return err
	}
	if !p.matches(record) {
		return nil
	}
	s.mu.Lock()
	p.description.RootRunID = record.description.RootRunID
	p.description.SnapshotID = record.description.SnapshotID
	s.mu.Unlock()
	n := &FanoutNotification{
		state: p.notification,
	}
	if record.description.State == StateAwaitingReceipt {
		if err := p.authorityError(); err != nil {
			return err
		}
		request, err := catalog.NewAcceptRequest(n, record)
		if err != nil {
			return err
		}
		p.stage("accept", request.state.description.IntentDigest)
		rpc, cancel := p.rpcContext(ctx, true)
		result.accept, err = catalog.Accept(rpc, request)
		cancel()
		if err != nil {
			// Lua 在首写前裁决的到期只结束当前提示，其他确定拒绝仍保留各自的监督结果。
			if p.fromSignalLoop && err == ErrFanoutAcceptRejected && result.accept != nil && result.accept.description.Code == "DEADLINE_EXPIRED" {
				return ErrFanoutAcceptExpired
			}
			return err
		}
		result.description.Accepted = true
		result.description.Code = "received"
		if err := p.authorityError(); err != nil {
			return err
		}
		record, err = p.read(ctx)
		if err != nil {
			return err
		}
		if !p.matches(record) {
			return nil
		}
	}
	if record.description.State != StateReceived {
		result.description.Code = "advanced"
		return nil
	}
	start, err := catalog.NewReceivedStartRequest(n, record)
	if err != nil {
		return err
	}
	result.description.Observed = true
	s.mu.Lock()
	p.description.RootRunID = record.description.RootRunID
	p.description.SnapshotID = record.description.SnapshotID
	s.mu.Unlock()
	// 持久记录已转成有界定位后不跨业务保存原正文，后续载荷由原执行器在持权窗口内重新验证。
	record = nil
	p.stage("ready", start.state.description.IntentDigest)
	ready, err := p.probeReady(ctx, start)
	if err != nil {
		return err
	}
	if ready.code == "STALE" {
		result.description.Code = "advanced"
		return nil
	}
	if ready.code == "WAIT" {
		result.description.Code = "waiting"
		result.description.NextVisibleAt = ready.visible
		result.description.RetryAfterMillis = ready.visible - ready.now
		return nil
	}
	// 子执行器和后续容量RPC需要自己的Source额度，不能带着父探测额度进入业务而造成MaxInFlight=1自阻塞。
	p.releaseProbe()
	if err := p.authorityError(); err != nil {
		return err
	}
	p.stage("handler", start.state.description.IntentDigest)
	result.execution, err = (&FanoutHandlerExecutor{
		state: s.executor,
	}).execute(ctx, start, p)
	result.description.HandlerInvoked = result.execution.Invoked
	if err == ErrFanoutHandlerCapacity && !result.execution.Invoked {
		return p.deferCapacity(ctx, result)
	}
	if err == ErrFanoutStartRejected && result.execution.Start != nil {
		switch start := result.execution.Start; start.description.Code {
		case "DEADLINE_EXPIRED":
			// 同槽脚本确认原窗口已截止，受管循环可舍弃本条提示而保留原看门依据。
			if p.fromSignalLoop {
				return ErrFanoutStartExpired
			}
		case "NOT_DUE":
			result.description.Code = "not_due"
			return nil
		case "STALE_READY":
			// 当前同一分片已被看门推进，只根据新观察预约后续提示；本次未取得执行权。
			result.description.Code = "waiting"
			result.description.NextVisibleAt = start.staleVisibleAt
			result.description.RetryAfterMillis = max(0, start.staleVisibleAt-start.staleNow)
			return nil
		}
	}
	if err == nil || result.execution.Finish != nil {
		result.description.Code = "handled"
	}
	return err
}

// matches 业务作用：在任何接收写入前拒绝已替换目标、进程、消息或分配的排队通知。
// 参数说明：
// - record：同稳定坐标最新读取的投影，缺席不是当前通知的接收许可。
// 返回：明确定位仍一致为true；只提供入口筛选，合同和完整权威仍由各实际动作复验。
func (p *fanoutNotificationCall) matches(record *FanoutShardRecord) bool {
	if record == nil || record.description == nil {
		return false
	}
	n, o := p.notification.description, record.description
	return o.TargetNodeIdentity == n.Receiver.Identity.NodeIdentity && o.TargetStartupID == n.Receiver.Identity.StartupID &&
		o.AssignmentEpoch == n.AssignmentEpoch && o.InboxMessageID == n.MessageID && o.WorkerName == n.Receiver.WorkerName
}

// stage 业务作用：在可能阻塞的Raw操作之前发布有界阶段与意图，使独立未知的归属可以即时观察。
// 参数说明：
// - stage：内部固定处理阶段。
// - intent：该阶段真实冻结的意图摘要。
// 返回：无；不保存正文、不登记发送或清除之前的Raw待核对账。
func (p *fanoutNotificationCall) stage(stage, intent string) {
	s := p.consumer
	s.mu.Lock()
	p.description.Stage = stage
	p.description.RequestIntentDigest = intent
	s.mu.Unlock()
}

// deferCapacity 业务作用：仅在原接收窗口仍开放而真实业务槽不足时显式延后当前Received，不把重复或停止解释为容量失联。
// 参数说明：
// - ctx：原业务协作取消及总预算，不为满载写入另开无约束时限。
// - result：保留原接收及执行器未调用事实的同一结果。
// 返回：原CONTINUE完整回执或固定拒绝，发送后未知仍由容量域先保护留账，不重放或重建消息。
func (p *fanoutNotificationCall) deferCapacity(ctx context.Context, result *FanoutNotificationResult) error {
	if err := p.authorityError(); err != nil {
		return err
	}
	record, err := p.read(ctx)
	if err != nil {
		return err
	}
	if !p.matches(record) || record.description.State != StateReceived {
		result.description.Code = "advanced"
		return nil
	}
	if err := p.authorityError(); err != nil {
		return err
	}
	catalog := &FanoutHandlerCatalog{
		state: p.consumer.catalog,
	}
	request, err := catalog.NewCapacityDeferRequest(record)
	if err != nil {
		return err
	}
	d := request.state.description
	s := p.consumer
	s.mu.Lock()
	p.description.Stage = "capacity"
	p.description.RequestIntentDigest = d.IntentDigest
	p.capacityKey = fanoutCapacityDeferPendingKey{
		fanoutID: d.FanoutID,
		seq:      d.Seq,
		epoch:    d.AssignmentEpoch,
		attempt:  d.Attempt,
		token:    d.AttemptToken,
		intent:   d.IntentDigest,
	}
	p.hasCapacityKey = true
	s.mu.Unlock()
	record = nil
	rpc, cancel := p.rpcContext(ctx, true)
	result.capacity, err = catalog.DeferForCapacity(rpc, request)
	cancel()
	if err == nil {
		result.description.Code = "capacity_deferred"
		if result.capacity.description.Code == "CAPACITY_EXHAUSTED" {
			result.description.Code = "capacity_exhausted"
		}
	}
	return err
}

// end 业务作用：在异常或已发布未决时先保护处理域，再保留原责任并完成最终诊断，实际退出才释放通知和探测资源。
// 参数说明：
// - result：同一调用已经获得的部分或完整事实。
// - err：调用方固定结局，异常不展开原panic或把已确认回执覆盖成未知。
// 返回：无；异常展开继续保持真实责任边界，任何未收口不会因日志或等待而自行清账。
func (p *fanoutNotificationCall) end(result *FanoutNotificationResult, err *error) {
	s := p.consumer
	defer p.release()
	if !p.returned {
		_ = recover()
		*err = ErrFanoutNotificationVerification
		p.protect()
	}
	s.mu.Lock()
	snapshot := fanoutNotificationCall{
		consumer:       s,
		notification:   p.notification,
		key:            p.key,
		description:    p.description,
		capacityKey:    p.capacityKey,
		hasCapacityKey: p.hasCapacityKey,
		acceptSent:     p.acceptSent,
		capacitySent:   p.capacitySent,
	}
	s.mu.Unlock()
	if pending, exists := snapshot.publishedPending(); exists {
		// 原意图已经证明未收口，先发布共同未决再等待最终消费者诊断，不重复增加角色任务账。
		s.executor.runtime.protectRuntimeHandler(true)
		p.protect()
		s.mu.Lock()
		s.pending[p.key] = pending
		s.mu.Unlock()
		if *err == nil || !p.returned {
			*err = ErrFanoutNotificationUnsettled
		}
	}
	s.observeNotification(result, *err)
}

// protect 业务作用：在最终诊断前关闭新通知、子业务及可选共同域，已有已授权命令和正在排干的回调继续承担原责任。
// 参数说明: 无。
// 返回：无；不取消已有业务续租、不清Raw或执行器账，不在保护锁内输出。
func (p *fanoutNotificationCall) protect() {
	s := p.consumer
	s.executor.runtime.protectRuntimeHandler(false)
	s.mu.Lock()
	s.stopped = true
	s.executor.mu.Lock()
	s.executor.stopped = true
	s.executor.mu.Unlock()
	s.mu.Unlock()
}

// release 业务作用：只在所有实际日志及异常展开结束后归还本通知资源，有界未决元数据仍留在独立账中。
// 参数说明: 无。
// 返回：无；不重复归还子RPC或业务permit，不把保留Pending解释为业务仍占有可执行权。
func (p *fanoutNotificationCall) release() {
	p.releaseProbe()
	s := p.consumer
	s.mu.Lock()
	delete(s.runs, p.key)
	s.workers[p.worker]--
	s.active--
	s.mu.Unlock()
}
