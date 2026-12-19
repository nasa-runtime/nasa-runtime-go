package job

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

type fanoutHandlerExecutionGuard struct {
	mu     sync.Mutex
	closed bool
	ctx    context.Context
	call   *fanoutHandlerCall
}

type fanoutHandlerWorkKey struct{}

// execute 业务作用：在完整本地预约内依次领取、冻结业务上下文、同步调用原函数并提交唯一结果。
// 参数说明：
// - ctx：原业务取消和父节点责任，持久收口保留值但不沿已结束业务取消提前退出。
// 返回：已有完整事实与固定错误；领取后任何未收口分支保留物理责任，不补偿、重发或另起业务任务。
func (c *fanoutHandlerCall) execute(ctx context.Context) (result FanoutHandlerExecutionResult, err error) {
	catalog := &FanoutHandlerCatalog{
		state: c.executor.catalog,
	}
	c.owner, err = catalog.NewFanoutAttempt(&FanoutStartRequest{
		state: c.request,
	})
	if err != nil {
		return result, err
	}
	if ctx.Err() != nil {
		return result, ErrLayoutContext
	}
	if c.authorityError() != nil {
		// 只读期间原提示已到期而登记仍有效时，未取得领取权的预约可以单独退出。
		if c.fromSignalLoop && !time.Now().Before(c.nodeDeadline) && c.registryAuthorityError() == nil {
			return result, ErrFanoutHandlerAuthority
		}
		c.stopAuthority()
		return result, ErrFanoutHandlerAuthority
	}
	rpc, cancel := c.rpcContext(ctx)
	c.startObserved = time.Now()
	config := c.executor.catalog.profile.description.Config
	usable := config.LeaseMillis - config.RenewRTTAllowanceMillis - config.ClockDriftAllowanceMillis
	c.startDeadline = c.startObserved.Add(time.Duration(max(usable, 0)) * time.Millisecond)
	deadline := c.startDeadline
	if c.nodeDeadline.Before(deadline) {
		deadline = c.nodeDeadline
	}
	bounded, stop := context.WithDeadline(rpc, deadline)
	if c.fromSignalLoop {
		bounded = context.WithValue(bounded, fanoutSignalWindowKey{}, fanoutSignalWindow{
			parent:   ctx,
			deadline: c.nodeDeadline,
		})
	}
	cancelStart := cancel
	c.startRPCStop = func() {
		stop()
		cancelStart()
	}
	c.startStop, c.startDone = make(chan struct{}), make(chan struct{})
	// 领取的网络和确认日志也消耗初始窗口；业务尚未开始时同样需要独立观察，不能等日志返回后才保护。
	go c.watchStart(bounded)
	// 实际发送授权由Raw内部hook登记，纯读取异常不能被猜作已经取得分片执行权。
	result.Start, err = c.owner.Start(bounded)
	c.startRPCStop()
	if err != nil {
		c.joinStartWatch()
		if result.Start == nil && err != ErrFanoutStartUnknown && err != ErrFanoutAttemptStopped {
			c.claimed = false
		}
		if result.Start != nil && result.Start.description.Code != "STARTED" && result.Start.description.Code != "ADOPTED" {
			c.claimed = false
		}
		if c.claimed {
			c.protectUnsettled()
		}
		return result, err
	}
	owner := c.owner.state
	owner.mu.Lock()
	c.leaseDeadline = owner.authorityStarted.Add(owner.budget)
	owner.mu.Unlock()
	if c.authorityError() != nil {
		c.stopAuthority()
		return result, ErrFanoutHandlerAuthority
	}
	if ctx.Err() != nil {
		c.protectUnsettled()
		return result, ErrLayoutContext
	}
	rpc, cancel = c.rpcContext(ctx)
	execution, loadErr := c.owner.LoadExecution(rpc)
	cancel()
	// 载荷读取及确认输出仍属于领取后的初始窗口，必须等其真实结束才交接给业务监督。
	c.joinStartWatch()
	if loadErr != nil {
		c.protectUnsettled()
		return result, loadErr
	}
	c.dynamic = c.executor.renewing
	business := c.businessContext(ctx)
	guard := &fanoutHandlerExecutionGuard{
		ctx:  business,
		call: c,
	}
	c.guard = guard
	managed := *execution.state
	managed.fanoutGuard = guard
	execution = &Execution{
		state: &managed,
	}
	if c.dynamic {
		c.supervision = newFanoutLeaseSupervision(c, ctx, business)
	}
	// 先安装独立监督再输出开始事件，控制输出堵塞不能延迟旧窗口或节点失权时的业务关闭。
	c.watchDone = make(chan struct{})
	c.watchStop = make(chan struct{})
	go c.watch(business)
	c.executor.logFanoutHandlerEvent(slog.LevelInfo, "RedisJob fanout handler invocation started", "started", 0, 0)
	var returned *Outcome
	var invocationErr error
	if guard.checkpoint() == nil {
		result.Invoked = true
		returned, invocationErr = invokeManagedHandler(c.executor.catalog.ordered[c.worker].handler, business, execution)
	} else if context.Cause(business) == nil || c.authorityError() != nil {
		c.stopAuthority()
		return result, ErrFanoutHandlerAuthority
	}
	cause := context.Cause(business)
	// 回调及defer已真实结束，先关闭所有业务副本；完成owner仍保留旧权威，不能用Revoke(false)误封正常出口。
	guard.close()
	c.cancel(errFanoutHandlerReturned)
	// 已授权续租仍可能解释或输出确认，必须等其真实结束才能提交完成，避免同一owner并行副作用。
	c.joinRenewal()
	c.joinWatch()
	if c.renewCancelled.Load() {
		cause = ErrFanoutAttemptCancelled
	}
	if cause != nil && cause != errFanoutHandlerReturned && cause != ErrFanoutHandlerAuthority {
		code := ResultCancelled
		if cause == ErrFanoutHandlerTimeout {
			code = ResultTimeout
		}
		result.Outcome, _ = NewOutcome(code, "fanout handler execution cancelled")
	} else if invocationErr != nil || returned == nil || returned.description == nil {
		result.Outcome, _ = NewOutcome(ResultRetry, "fanout handler invocation failed")
		invocationErr = ErrFanoutHandlerInvocation
		c.executor.observeFanoutHandlerFailure(ErrFanoutHandlerInvocation)
	} else {
		frozen := *returned
		result.Outcome = &frozen
	}
	if c.authorityError() != nil {
		c.stopAuthority()
		return result, ErrFanoutHandlerAuthority
	}
	// 业务已经真实退出，完成使用独立取消链和原截止；移除caller取消不增加节点或attempt预算。
	rpc, cancel = c.rpcContext(context.WithoutCancel(ctx))
	result.Finish, err = c.owner.Finish(rpc, result.Outcome)
	cancel()
	if err != nil {
		c.protectUnsettled()
		return result, err
	}
	c.claimed = false
	c.executor.recoverFanoutHandlerEvent(10)
	c.executor.recoverFanoutHandlerEvent(6)
	c.executor.logFanoutHandlerEvent(slog.LevelInfo, "RedisJob fanout handler invocation completed", "completed", 0, 0)
	if invocationErr != nil {
		return result, ErrFanoutHandlerInvocation
	}
	return result, nil
}

// rpcContext 业务作用：把内部真实命令限定在30秒和当前已确认权威共同截止内，并安装仅内部可见的未决保护。
// 参数说明：
// - parent：本阶段取消来源，完成阶段只保留原值和父节点责任。
// 返回：独立可取消预算，过期时立即取消；私有受管hook不传入业务上下文，不接管回调任意派生Raw命令。
func (c *fanoutHandlerCall) rpcContext(parent context.Context) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(30 * time.Second)
	node, lease := c.nodeDeadline, c.leaseDeadline
	if c.dynamic {
		node, lease = c.currentFanoutDeadlines()
	}
	for _, bound := range []time.Time{node, lease} {
		if !bound.IsZero() && bound.Before(deadline) {
			deadline = bound
		}
	}
	if c.executor.runtime != nil {
		parent = context.WithValue(parent, runtimeHandlerAdmissionKey{}, c.executor.runtime.admission)
	}
	return context.WithDeadline(context.WithValue(parent, fanoutHandlerWorkKey{}, c), deadline)
}

// businessContext 业务作用：组合caller与定义时限，初始模式冻结权威截止，动态模式由独立监督复验已确认节点和租约。
// 参数说明：
// - parent：原业务取消来源及公开业务值，不包含内部RPC的受管hook。
// 返回：最早业务期限生效的上下文；所有timer在真实退出时清理，动态权威不由无法延展的旧timer决定。
func (c *fanoutHandlerCall) businessContext(parent context.Context) context.Context {
	ctx, cancel := context.WithCancelCause(parent)
	c.cancel = cancel
	if !c.dynamic {
		for _, deadline := range []time.Time{c.nodeDeadline, c.leaseDeadline} {
			var stop context.CancelFunc
			ctx, stop = context.WithDeadlineCause(ctx, deadline, ErrFanoutHandlerAuthority)
			c.deadlines = append(c.deadlines, stop)
		}
	}
	config := c.executor.catalog.profile.description.Config
	definition := c.executor.catalog.ordered[c.worker].declaration.definition.description
	millis := min(definition.TimeoutMillis, config.MaxRunDurationMillis)
	ctx, stop := context.WithTimeoutCause(ctx, time.Duration(millis)*time.Millisecond, ErrFanoutHandlerTimeout)
	c.deadlines = append(c.deadlines, stop)
	return ctx
}

// authorityError 业务作用：复验构造模式允许的已确认窗口及私有节点、attempt，协作取消不能掩盖真正失权或过期。
// 参数说明: 无。
// 返回：仍活的原预算可收口时nil；节点未决、撤权、旧窗口耗尽或owner失败固定拒绝。已有责任可沿完整DRAINING排干，新准入另要求ACTIVE。
func (c *fanoutHandlerCall) authorityError() error {
	if c.failed.Load() || c.nodeAuthorityError() != nil ||
		(!c.dynamic && !c.leaseDeadline.IsZero() && !time.Now().Before(c.leaseDeadline)) {
		return ErrFanoutHandlerAuthority
	}
	if c.owner == nil {
		return nil
	}
	owner := c.owner.state
	owner.mu.Lock()
	local := owner.fanoutAuthorityErrorLocked(time.Now())
	if !owner.started && local == ErrFanoutAttemptInactive {
		local = nil
	}
	if local == ErrFanoutAttemptCancelled && !owner.completionBlocked && !owner.expired &&
		owner.remainingFanoutAttemptLocked(time.Now()) > 0 {
		local = nil
	}
	owner.mu.Unlock()
	if local != nil {
		return ErrFanoutHandlerAuthority
	}
	return nil
}

// nodeAuthorityError 业务作用：复验原私有节点，初始及准备阶段冻结捕获截止，动态业务只使用当前实际确认的存活窗口。
// 参数说明: 无。
// 返回：原节点仍可承担已有责任时nil，过期、未决或撤权固定拒绝；本函数不输出锁内日志。
func (c *fanoutHandlerCall) nodeAuthorityError() error {
	if !c.dynamic && !time.Now().Before(c.nodeDeadline) {
		return ErrFanoutHandlerAuthority
	}
	return c.registryAuthorityError()
}

// registryAuthorityError 业务作用：独立复验当前登记存活，区分原通知窗口耗尽与节点真实失权。
// 参数说明: 无。
// 返回：登记仍有可信权威时为 nil，确认缺席、注销或续报未决时拒绝。
func (c *fanoutHandlerCall) registryAuthorityError() error {
	registry := c.executor.catalog.registry
	registry.mu.Lock()
	// 真实心跳在途仍只沿旧确认预算；命令退出后未决或注销不能继续充当节点权威。
	valid := registry.checkLivenessLocked(time.Now()) == nil && !registry.registrationUncertain &&
		!registry.unregistered && (registry.pendingHeartbeat == nil || registry.active)
	registry.mu.Unlock()
	if !valid {
		return ErrFanoutHandlerAuthority
	}
	return nil
}

// checkpoint 业务作用：让受管业务副本同时服从业务取消、初始截止、当前节点和原owner门禁。
// 参数说明: 无。
// 返回：当前业务可执行时nil；已退出或取消为固定停止，真正失权为权威错误，后续外部写入仍须fencing及幂等。
func (g *fanoutHandlerExecutionGuard) checkpoint() error {
	g.mu.Lock()
	closed := g.closed
	call := g.call
	g.mu.Unlock()
	if closed || call == nil || g.ctx.Err() != nil {
		return ErrFanoutAttemptStopped
	}
	if call.authorityError() != nil {
		return ErrFanoutHandlerAuthority
	}
	return call.owner.Checkpoint()
}

// close 业务作用：在回调及defer退出后永久关闭保存的业务副本，不撤销本地owner尚可收口的旧权威。
// 参数说明: 无。
// 返回：无；不等待任意派生goroutine、不发命令，也不提前释放执行域的容量或物理责任。
func (g *fanoutHandlerExecutionGuard) close() {
	g.mu.Lock()
	g.closed = true
	g.call = nil
	g.mu.Unlock()
}

// cancellationRequested 业务作用：交付业务取消与已知协作取消事实，不把正常回调返回或真正失权冒作业务取消。
// 参数说明: 无。
// 返回：实际业务取消为真；正常返回及权威关闭不推断为取消，不访问Redis。
func (g *fanoutHandlerExecutionGuard) cancellationRequested() bool {
	cause := context.Cause(g.ctx)
	return cause != nil && cause != errFanoutHandlerReturned && cause != ErrFanoutHandlerAuthority
}

// watch 业务作用：独立观察业务取消及私有节点变化，保护先于可能阻塞的输出，最终输出仍是实际在途责任。
// 参数说明：
// - business：已组合定义时限及原初始窗口的实际业务上下文。
// 返回：业务结束或已保护并完成诊断后退出，调用方必须join真实done，取消不能代替监督日志退出。
func (c *fanoutHandlerCall) watch(business context.Context) {
	defer close(c.watchDone)
	timer := time.NewTicker(50 * time.Millisecond)
	defer timer.Stop()
	logged := make(chan struct{}, 2)
	pending := 0
	stopping, authorityReported := false, false
	stop, businessDone := c.watchStop, business.Done()
	// report 业务作用：把最多一次业务取消和一次失权诊断独立交付，输出阻塞时仍能继续复验旧权威。
	// 参数说明：
	// - failure：固定业务取消、超时或权威错误，不承载任意异常正文。
	// 返回：无；有界完成通知必须全部取得，监督者才算真实退出。
	report := func(failure error) {
		pending++
		go func() {
			defer func() {
				_ = recover()
				logged <- struct{}{}
			}()
			c.executor.observeFanoutHandlerFailure(failure)
		}()
	}
	for {
		if stopping && pending == 0 && businessDone == nil {
			return
		}
		select {
		case <-stop:
			stopping, stop = true, nil
		case <-logged:
			pending--
		case <-businessDone:
			businessDone = nil
			cause := context.Cause(business)
			if cause == errFanoutHandlerReturned {
				continue
			}
			if cause == ErrFanoutHandlerAuthority || c.authorityError() != nil {
				c.stopAuthority()
				if !authorityReported {
					authorityReported = true
					report(ErrFanoutHandlerAuthority)
				}
			} else if cause == ErrFanoutHandlerTimeout {
				report(ErrFanoutHandlerTimeout)
			} else {
				report(context.Canceled)
			}
		case <-timer.C:
			if !authorityReported && c.authorityError() != nil {
				// 节点或旧租约失权立即关闭业务和完成门禁，不能等待Handler或日志结束后才保护。
				c.stopAuthority()
				authorityReported = true
				report(ErrFanoutHandlerAuthority)
			}
		}
	}
}

// joinWatch 业务作用：把独立监督及其日志纳入完成与容量释放的真实退出边界。
// 参数说明: 无。
// 返回：监督者实际结束后返回，没有监督者时无操作，不重新开放业务。
func (c *fanoutHandlerCall) joinWatch() {
	if c.watchDone != nil {
		c.watchStopOnce.Do(func() {
			close(c.watchStop)
		})
		<-c.watchDone
	}
}

// stopAuthority 业务作用：在诊断之前关闭真正失权owner的业务和完成权，已领取时同步保留待核对责任。
// 参数说明: 无。
// 返回：无；不强停Handler、不重发命令，未知或未收口账不会因取消而清除。
func (c *fanoutHandlerCall) stopAuthority() {
	c.failed.Store(true)
	// 真正失权先关闭共同新入口，已有另一角色业务仍沿自己的原窗口收口。
	c.executor.runtime.protectRuntimeHandler(false)
	if c.owner != nil {
		owner := c.owner.state
		owner.mu.Lock()
		owner.revoked, owner.completionBlocked = true, true
		owner.mu.Unlock()
	}
	c.executor.mu.Lock()
	c.executor.stopped = true
	c.executor.mu.Unlock()
	if c.granted.Load() || c.unsettled.Load() {
		c.protectUnsettled()
	}
	if c.cancel != nil {
		c.cancel(ErrFanoutHandlerAuthority)
	}
}

// protectUnsettled 业务作用：在任何日志前保留已领取未收口的原物理责任，并关闭执行域及绑定父节点的新准入。
// 参数说明: 无。
// 返回：无；只存有界身份及意图，不保留正文，不解除active，不重放或清除原Raw未决。
func (c *fanoutHandlerCall) protectUnsettled() {
	c.executor.runtime.protectRuntimeHandler(true)
	c.unsettled.Store(true)
	attempt, token := int32(0), int64(0)
	completion := ""
	if c.owner != nil {
		owner := c.owner.state
		owner.mu.Lock()
		attempt, token = owner.attempt, owner.token
		if owner.completionIntent != nil {
			completion = owner.completionIntent.intent
		}
		owner.mu.Unlock()
	}
	s := c.executor
	s.mu.Lock()
	s.stopped = true
	record, exists := s.runs[c.key]
	if exists {
		if !record.unsettled {
			s.unsettled++
		}
		record.unsettled = true
		if attempt > 0 {
			record.description.Attempt, record.description.AttemptToken = attempt, token
		}
		if completion != "" {
			record.description.CompletionIntentDigest = completion
		}
		s.runs[c.key] = record
	}
	s.mu.Unlock()
	protectOrdinaryUnknown(c.parent, ErrFanoutHandlerUnsettled)
}

// protectFanoutHandlerUnsettled 业务作用：让内部Raw或已领取后的本地失败在自身诊断前同步保护物理责任，纯读取异常不伪造已领取。
// 参数说明：
// - ctx：仅执行器内部RPC安装的原责任上下文，保留父节点但不向业务暴露该hook。
// - sentUnknown：为真表示Raw已经确认发送授权且结局不明确，必须保留物理待核对责任。
// 返回：无；独立Raw调用没有此标记，不改另一执行域，不释放真实容量或重新发送。
func protectFanoutHandlerUnsettled(ctx context.Context, sentUnknown bool) {
	call, _ := ctx.Value(fanoutHandlerWorkKey{}).(*fanoutHandlerCall)
	if call != nil {
		call.executor.runtime.protectRuntimeHandler(sentUnknown || call.claimed)
		call.executor.mu.Lock()
		call.executor.stopped = true
		call.executor.mu.Unlock()
		if sentUnknown || call.claimed {
			call.protectUnsettled()
		}
	}
}

// authorizeFanoutHandlerStart 业务作用：保留 Raw 领取的原受管责任，让监督区分客户端等待连接和可能已发送的领取。
// 参数说明：
// - call：从原内部领取RPC提取的私有执行者，独立Raw领取为空。
// - deadline：最终领取命令的实际截止。
// - write：与实际领取命令绑定的独立发送进度。
// 返回：仍可发送时记录真实责任并返回 true。信号已到期或监督已经保护时返回 false。
func authorizeFanoutHandlerStart(call *fanoutHandlerCall, deadline time.Time, write *fanoutWriteAttempt) bool {
	if call == nil {
		return true
	}
	if call.fromSignalLoop {
		call.startMu.Lock()
		defer call.startMu.Unlock()
		// 与领取监督串行复验实际发送窗口，监督已判定过期后不能再发持久命令。
		if !time.Now().Before(deadline) || call.failed.Load() {
			return false
		}
		call.startWrite = write
	}
	call.claimed = true
	return true
}

// observeFanoutHandlerStartResult 业务作用：在Raw日志之前保存实际领取事实，使日志异常退出也保留正确token，确定拒绝不冒作未决。
// 参数说明：
// - ctx：原内部领取RPC的私有受管上下文。
// - result：严格解释的原完整回复或nil，不从公开描述恢复。
// 返回：无；已知授权只保存有界身份，不采用本地预算、不执行Handler、不清除其它Raw账。
func observeFanoutHandlerStartResult(ctx context.Context, result *FanoutStartResult) {
	call, _ := ctx.Value(fanoutHandlerWorkKey{}).(*fanoutHandlerCall)
	if call == nil || result == nil {
		return
	}
	d := result.description
	if d.Code != "STARTED" && d.Code != "ADOPTED" {
		call.claimed = false
		return
	}
	call.claimed = true
	call.granted.Store(true)
	config := call.executor.catalog.profile.description.Config
	span := min(d.LeaseUntil, result.authorityUntil) - d.RedisNow - config.RenewRTTAllowanceMillis - config.ClockDriftAllowanceMillis
	deadline := call.startObserved
	if span > 0 && span <= MaxRuntimeDurationMillis {
		deadline = deadline.Add(time.Duration(span) * time.Millisecond)
	}
	call.startMu.Lock()
	if deadline.Before(call.startDeadline) {
		call.startDeadline = deadline
	}
	call.startMu.Unlock()
	s := call.executor
	s.mu.Lock()
	record, exists := s.runs[call.key]
	if exists {
		record.description.Attempt, record.description.AttemptToken = d.Attempt, d.AttemptToken
		s.runs[call.key] = record
	}
	s.mu.Unlock()
	if call.failed.Load() {
		// 已失权后到达的完整领取只保存事实并保留收口责任，不能借迟到ACK重新开放业务。
		call.protectUnsettled()
	}
}

// end 业务作用：异常及正常展开都等实际业务、监督和诊断退出，再解除容量；未收口只保留有界物理账。
// 参数说明: 无。
// 返回：无；Goexit不丢失已领取责任，完整完成不变成假Unknown，清理不等待任意未受管子任务。
func (c *fanoutHandlerCall) end() {
	defer c.releaseWork()
	if c.guard != nil {
		c.guard.close()
	}
	if c.cancel != nil {
		c.cancel(errFanoutHandlerReturned)
	}
	if c.startRPCStop != nil {
		c.startRPCStop()
	}
	if c.claimed || c.unsettled.Load() {
		// 正常返回错误与异常展开都不能假称已收口；先保存物理账再等待或记录诊断。
		c.protectUnsettled()
	} else if !c.returned {
		c.executor.runtime.protectRuntimeHandler(false)
		c.executor.mu.Lock()
		c.executor.stopped = true
		c.executor.mu.Unlock()
	}
	c.joinStartWatch()
	c.joinRenewal()
	c.joinWatch()
	for _, cancel := range c.deadlines {
		cancel()
	}
	if c.owner != nil {
		owner := c.owner.state
		owner.mu.Lock()
		owner.revoked, owner.completionBlocked = true, true
		owner.mu.Unlock()
	}
	if c.unsettled.Load() {
		c.executor.observeFanoutHandlerFailure(ErrFanoutHandlerUnsettled)
	} else if !c.returned {
		c.executor.observeFanoutHandlerAbnormalExit()
	}
}

// releaseWork 业务作用：在真实尾部归还总与Worker容量，完整完成删除物理key，未收口保留元数据供独立核对。
// 参数说明: 无。
// 返回：无；不清Raw、父节点或另一物理片未决，不在锁内日志。
func (c *fanoutHandlerCall) releaseWork() {
	s := c.executor
	s.mu.Lock()
	if !c.unsettled.Load() {
		delete(s.runs, c.key)
	}
	s.workers[c.worker]--
	s.active--
	s.runtime.releaseRuntimeWork(runtimeHandlerFanout)
	s.mu.Unlock()
}
