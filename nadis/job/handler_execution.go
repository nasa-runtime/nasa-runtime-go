package job

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

type handlerExecutionGuard struct {
	mu          sync.Mutex
	closed      bool
	controlDone chan struct{}
	call        *handlerCall
	ctx         context.Context
	registry    *executorRegistryState
	owner       *runAttemptState
	renewing    bool
}

// execute 业务作用：在既有本地责任内顺序推进领取、冻结载荷、同步业务和唯一持久出口。
// 参数说明：
// - ctx：宿主原业务取消上下文，不把取消转换为业务已退出。
// 返回：已知完成后仅向所属节点提示原分片复查，返回已知事实及固定错误；任何已领取但未确认完成的分支均保留待核对责任。
func (c *handlerCall) execute(ctx context.Context) (result HandlerExecutionResult, err error) {
	p := &RuntimeProfile{state: c.executor.catalog.profile}
	c.owner, err = p.NewRunAttempt(&RunStartRequest{state: c.request})
	if err != nil {
		return result, err
	}
	c.owner.state.managedRenewal = c.executor.renewing
	rpc, cancel := c.rpcContext(ctx)
	// 先保留可能已经领取的责任；中途panic或Goexit不能把未知发送当作未执行。
	c.claimed = true
	result.Start, err = c.owner.Start(rpc)
	cancel()
	if err != nil {
		if result.Start == nil && err != ErrRunStartUnknown && err != ErrRunAttemptStopped {
			c.claimed = false
		}
		if result.Start != nil && result.Start.description != nil {
			code := result.Start.description.Code
			if code != RunStartStarted && code != RunStartAdopted {
				c.claimed = false
			}
		}
		c.unsettled = c.claimed
		return result, err
	}
	s := c.owner.state
	s.mu.Lock()
	c.leaseDeadline = s.authorityStarted.Add(s.budget)
	s.mu.Unlock()
	if c.authorityError() != nil || ctx.Err() != nil {
		c.unsettled = true
		return result, ErrHandlerAuthority
	}
	rpc, cancel = c.rpcContext(ctx)
	execution, loadErr := c.owner.LoadExecution(rpc)
	cancel()
	if loadErr != nil {
		c.unsettled = true
		return result, loadErr
	}
	business := c.businessContext(ctx)
	guard := &handlerExecutionGuard{
		call:     c,
		ctx:      business,
		registry: c.executor.catalog.registry,
		owner:    c.owner.state,
		renewing: c.executor.renewing,
	}
	c.guard = guard
	managed := *execution.state
	managed.guard = guard
	execution = &Execution{state: &managed}
	if c.executor.renewing {
		c.supervision = newHandlerLeaseSupervision(c, ctx, business)
	}
	// 先安装截止观察再输出开始事件；输出阻塞期间仍取消业务上下文，之后必须重新过门禁。
	c.watchDone = make(chan struct{})
	c.watchStop = context.AfterFunc(business, func() {
		defer close(c.watchDone)
		cause := context.Cause(business)
		if cause != errHandlerReturned && cause != ErrRunAttemptTransferred {
			kind := 9
			if cause == ErrHandlerTimeout {
				kind = 6
			} else if cause == ErrHandlerAuthority {
				kind = 5
			}
			c.executor.observeHandlerFailure(kind)
		}
	})
	c.executor.logHandlerEvent(slog.LevelInfo, "RedisJob handler invocation started", "started", 0, 0)
	if guard.checkpoint() != nil {
		c.unsettled = true
		return result, ErrHandlerAuthority
	}
	result.Invoked = true
	result.Outcome, err = invokeManagedHandler(c.executor.catalog.ordered[c.worker].handler, business, execution)
	cause := context.Cause(business)
	// 回调及defer已经返回，先撤回向业务交付的执行权，再构造持久出口，迟到子任务不能继续使用checkpoint。
	c.cancel(errHandlerReturned)
	guard.closeAndWait()
	c.joinRenewal()
	c.joinWatch()
	if transferred, _, _ := c.fanoutTransfer(); transferred {
		err = c.completeFanoutTransfer(&result)
		return result, err
	}
	invocationErr := err
	if cause != nil && cause != errHandlerReturned {
		code := ResultCancelled
		if cause == ErrHandlerTimeout {
			code = ResultTimeout
		}
		result.Outcome, _ = NewOutcome(code, "handler execution cancelled")
	} else if err != nil || result.Outcome == nil || result.Outcome.description == nil {
		result.Outcome, _ = NewOutcome(ResultRetry, "handler invocation failed")
		invocationErr = ErrHandlerInvocation
		c.executor.observeHandlerFailure(7)
	}
	if c.authorityError() != nil {
		c.unsettled = true
		return result, ErrHandlerAuthority
	}
	finish, err := p.NewRunFinishRequestFromOutcome(
		&ExecutorDeclaration{state: c.request.declaration},
		c.request.description.RunID,
		c.owner.state.token,
		result.Outcome,
	)
	if err != nil {
		c.unsettled = true
		return result, err
	}
	// caller取消只撤回业务意图，持久收口使用独立且不超过原权威窗口的预算；此时业务已经真实返回。
	rpc, cancel = c.rpcContext(context.WithoutCancel(ctx))
	result.Finish, err = p.FinishRun(rpc, finish)
	cancel()
	if err != nil {
		c.unsettled = true
		return result, err
	}
	c.claimed = false
	// 仅在原持权完成得到完整回执后通知本节点。固定延迟的后继也由完成脚本建立，
	// 它可与串行交接同时出现，必须重新读取 Redis，不能把提示直接当成投递权。
	if loop := c.executor.maintenance; loop != nil {
		receipt := result.Finish.description
		definition := c.request.declaration.definition.description
		if receipt.WakeDelayMillis >= 0 || definition.ScheduleType == ScheduleFixedDelay {
			loop.hintCompletion(c.request.description.Shard)
		}
	}
	if invocationErr == nil && cause == nil {
		for _, kind := range []int{5, 6, 7, 9} {
			c.executor.recoverHandlerEvent(kind)
		}
	}
	c.executor.logHandlerEvent(slog.LevelInfo, "RedisJob handler invocation completed", "completed", 0, 0)
	return result, invocationErr
}

// rpcContext 业务作用：把单次真实Redis调用限定在原节点、已确认租约及30秒共同预算内，安装可选共同域保护而不重置已消耗时间。
// 参数说明：
// - parent：本阶段协作取消来源；完成阶段只保留值而移除已结束的业务取消。
// 返回：独立可取消上下文，最早截止已经过去时立即取消；调用方仍须等真实I/O退出。
func (c *handlerCall) rpcContext(parent context.Context) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(30 * time.Second)
	node, lease := c.currentAuthorityDeadlines()
	for _, bound := range []time.Time{node, lease} {
		if !bound.IsZero() && bound.Before(deadline) {
			deadline = bound
		}
	}
	if c.executor.runtime != nil {
		parent = context.WithValue(parent, runtimeHandlerAdmissionKey{}, c.executor.runtime.admission)
	}
	return context.WithDeadline(parent, deadline)
}

// businessContext 业务作用：为同步Handler组合业务取消及定义时限，普通模式同时固定初始窗口，自动续租模式由独立监督者撤权。
// 参数说明：
// - parent：宿主原业务上下文。
// 返回：最早截止生效的上下文；毫秒先受运行上限约束再转Duration，全部timer在真实退出时清理。
func (c *handlerCall) businessContext(parent context.Context) context.Context {
	ctx, cancel := context.WithCancelCause(parent)
	c.cancel = cancel
	if !c.executor.renewing {
		for _, deadline := range []time.Time{c.nodeDeadline, c.leaseDeadline} {
			var stop context.CancelFunc
			ctx, stop = context.WithDeadlineCause(ctx, deadline, ErrHandlerAuthority)
			c.deadlines = append(c.deadlines, stop)
		}
	}
	config := c.executor.catalog.profile.description.Config
	millis := min(c.request.declaration.definition.description.TimeoutMillis, config.MaxRunDurationMillis)
	ctx, stop := context.WithTimeoutCause(ctx, time.Duration(millis)*time.Millisecond, ErrHandlerTimeout)
	c.deadlines = append(c.deadlines, stop)
	return ctx
}

// authorityError 业务作用：在业务进入和持久出口前核对原节点及attempt，不能用业务取消覆盖失权原因。
// 参数说明: 无。
// 返回：仍具已确认窗口时nil；节点失权、截止或owner拒绝均返回固定权威错误，不输出锁内日志。
func (c *handlerCall) authorityError() error {
	if c.executor.renewing {
		if c.supervision != nil && c.supervision.failed.Load() {
			return ErrHandlerAuthority
		}
		allowCancellation := c.supervision != nil && c.supervision.cancelled.Load()
		return c.renewingAuthorityError(allowCancellation)
	}
	if !time.Now().Before(c.nodeDeadline) || !c.leaseDeadline.IsZero() && !time.Now().Before(c.leaseDeadline) {
		return ErrHandlerAuthority
	}
	r := c.executor.catalog.registry
	r.mu.Lock()
	valid := r.checkLivenessLocked(time.Now()) == nil && !r.registrationUncertain && r.pendingHeartbeat == nil
	r.mu.Unlock()
	if !valid {
		return ErrHandlerAuthority
	}
	if c.owner != nil {
		s := c.owner.state
		s.mu.Lock()
		err := s.authorityErrorLocked(time.Now())
		s.mu.Unlock()
		if err != nil {
			return ErrHandlerAuthority
		}
	}
	return nil
}

// checkpoint 业务作用：同步观察业务取消、节点撤权与原attempt门禁，避免回调通过保存的执行对象绕过退出边界。
// 参数说明: 无。
// 返回：当前安全点可用为nil；取消或失权返回固定错误，后续业务副作用仍须fencing和幂等。
func (g *handlerExecutionGuard) checkpoint() error {
	g.mu.Lock()
	closed := g.closed
	g.mu.Unlock()
	if closed {
		return ErrRunAttemptStopped
	}
	if g.ctx.Err() != nil {
		return ErrRunAttemptStopped
	}
	r := g.registry
	r.mu.Lock()
	valid := r.checkLivenessLocked(time.Now()) == nil && !r.registrationUncertain && (r.pendingHeartbeat == nil || g.renewing && r.active)
	r.mu.Unlock()
	if !valid {
		return ErrHandlerAuthority
	}
	g.owner.mu.Lock()
	err := g.owner.authorityErrorLocked(time.Now())
	if err == nil && g.owner.preparing {
		err = ErrRunAttemptPreparing
	}
	g.owner.mu.Unlock()
	return err
}

// invokeManagedHandler 业务作用：同步调用原函数并在其defer真实展开后分类panic，不读取任意错误或panic正文。
// 参数说明：
// - handler：冻结绑定中的原函数。
// - ctx：已组合的实际业务取消上下文。
// - execution：共享权威且在回调返回后永久关闭的冻结执行对象。
// 返回：显式业务结果及固定异常；Goexit继续展开外层责任守卫，不转成成功或另起业务协程。
func invokeManagedHandler(handler Handler, ctx context.Context, execution *Execution) (outcome *Outcome, err error) {
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			outcome, err = nil, ErrHandlerInvocation
		}
	}()
	outcome, err = handler(ctx, execution)
	completed = true
	if err != nil {
		err = ErrHandlerInvocation
	}
	return outcome, err
}

// joinWatch 业务作用：停止尚未启动的截止观察或等待其最终日志真实返回，不能提前释放调用容量。
// 参数说明: 无。
// 返回：观察者全部退出；没有观察者时无操作，不撤销业务已经发生的取消。
func (c *handlerCall) joinWatch() {
	if c.watchStop != nil {
		if c.watchStop() {
			close(c.watchDone)
		}
		<-c.watchDone
		c.watchStop = nil
	}
}

// end 业务作用：在所有真实出口归还本地容量，异常展开和未收口领取先永久关门并保留有界待核对身份。
// 参数说明: 无。
// 返回：无；Goexit不会丢失责任，保护和业务撤权在日志之前发布，最终释放只发生在观察者与日志返回之后。
func (c *handlerCall) end() {
	s := c.executor
	if c.cancel != nil {
		c.cancel(errHandlerReturned)
	}
	if c.guard != nil {
		c.guard.closeAndWait()
	}
	if transferred, unknown, _ := c.fanoutTransfer(); transferred {
		c.claimed = unknown
		c.unsettled = unknown
	}
	if !c.returned {
		c.unsettled = c.claimed
	}
	if c.unsettled || !c.returned {
		// 共同角色在任何末尾诊断前一起关门；只有真实未收口证据才发布共同未决。
		s.runtime.protectRuntimeHandler(c.unsettled)
		s.mu.Lock()
		// 持久结局不明时不能再领取新的业务；Run坐标只保留在容量上界内，等待显式远端核对。
		s.admission.close()
		s.stopped = true
		if c.unsettled {
			if !s.runs[c.key] {
				s.runs[c.key] = true
				s.unsettled++
			}
		}
		s.mu.Unlock()
	}
	if c.cancel != nil {
		c.cancel(errHandlerReturned)
	}
	if c.owner != nil {
		c.owner.state.mu.Lock()
		c.owner.state.revoked = true
		c.owner.state.mu.Unlock()
	}
	c.joinRenewal()
	c.joinWatch()
	for _, cancel := range c.deadlines {
		cancel()
	}
	if c.unsettled || !c.returned {
		s.observeHandlerFailure(4)
	}
	s.mu.Lock()
	if !c.unsettled {
		delete(s.runs, c.key)
	}
	s.workers[c.worker]--
	s.active--
	s.runtime.releaseRuntimeWork(runtimeHandlerOrdinary)
	if s.active == 0 {
		close(s.idle)
	}
	s.mu.Unlock()
}
