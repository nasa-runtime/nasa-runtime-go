package job

import (
	"context"
	"errors"
	"time"
)

type ordinaryNodeCall struct {
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

type ordinaryNodeChild struct {
	done chan struct{}
	err  error
}

// startOrdinaryChild 业务作用：保留固定子owner及全部退出日志的真实责任，启动屏障关闭后仍须复验共同准入。
// 参数说明：
// - ctx：该子owner独立的协作取消，排干心跳不继承业务侧取消。
// - barrier：完整登记或首次心跳确认后的单次启动屏障。
// - run：原私有子owner的同步入口，不调用外部自定义控制函数。
// 返回：唯一真实完成通知；子owner意外退出先关闭整个节点新业务，不丢弃其固定错误。
func (s *ordinaryNodeState) startOrdinaryChild(ctx context.Context, barrier <-chan struct{}, run func(context.Context) error) *ordinaryNodeChild {
	child := &ordinaryNodeChild{done: make(chan struct{})}
	go func() {
		completed := false
		defer func() {
			if !completed {
				_ = recover()
				child.err = ErrOrdinaryNodeUnknown
			}
			// 子owner的真实退出永远不是继续开放其它阶段的依据，关闭通知先于交付错误。
			s.admission.close()
			close(child.done)
		}()
		select {
		case <-barrier:
			if !s.admission.closed() && ctx.Err() == nil {
				child.err = run(ctx)
			}
		case <-s.admission.done:
		case <-ctx.Done():
		}
		completed = true
	}()
	return child
}

// startOrdinaryControl 业务作用：把启动或注销的全部真实I/O及日志放入唯一可join调用，主控独立监督期限和准入。
// 参数说明：
// - parent：只继承原生命期的值，不让已取消的业务上下文跳过注销。
// - operation：本装配层固定的启动或注销步骤，共享一次最多30秒总预算。
// 返回：包含实际期限及完成通知的唯一调用；异常先关闭准入，完成前仍保留Calling责任。
func (s *ordinaryNodeState) startOrdinaryControl(parent context.Context, operation func(context.Context) error) *ordinaryNodeCall {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), MaxLayoutCallTimeout)
	call := &ordinaryNodeCall{
		ctx:    ctx,
		cancel: cancel,
		done:   make(chan struct{}),
	}
	s.mu.Lock()
	s.calling = true
	s.mu.Unlock()
	go func() {
		completed := false
		defer func() {
			if !completed {
				_ = recover()
				call.err = ErrOrdinaryNodeUnknown
			}
			if call.err != nil {
				s.admission.close()
			}
			close(call.done)
		}()
		call.err = operation(ctx)
		completed = true
	}()
	return call
}

// ordinaryStartup 业务作用：完整登记全部原绑定，再等待首次心跳真实确认，复验未停止后才启动消费与维护。
// 参数说明：
// - ctx：包括启动日志、全量登记、首次心跳及生效日志的共同预算。
// - registered：全部登记及日志真实退出后的私有心跳屏障。
// - ready：首次心跳完整确认后的私有业务屏障。
// 返回：启动及生效日志完成时成功，任一拒绝或迟到确认停止后续阶段，不管理共享定义或重发未知登记。
func (s *ordinaryNodeState) ordinaryStartup(ctx context.Context, registered, ready chan struct{}) error {
	s.recoverOrdinaryNode(1)
	jobLogger.Info("RedisJob ordinary node started", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "node_id", s.id, "operation", "ordinary_node", "workers", s.dispatch.workers)
	// 派发可能进入串行领取，发布可执行成员前须确认真实来源允许访问同槽的领取索引。
	if err := s.profile.probeLuaKeyAccess(ctx); err != nil {
		return err
	}
	r := &ExecutorRegistry{state: s.registry}
	for _, declaration := range s.registry.declarations {
		if err := s.ordinaryStartupAdmission(ctx); err != nil {
			return err
		}
		s.mu.Lock()
		// 从第一次登记调用前保留全量注销责任，不把丢失回执误判为没有发布成员。
		s.touched = true
		s.mu.Unlock()
		if _, err := r.Register(ctx, &ExecutorDeclaration{state: declaration}, ExecutorActive); err != nil {
			return err
		}
	}
	if err := s.ordinaryStartupAdmission(ctx); err != nil {
		return err
	}
	close(registered)
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := s.ordinaryStartupAdmission(ctx); err != nil {
			return err
		}
		s.heartbeat.mu.Lock()
		confirmed := s.heartbeat.active && !s.heartbeat.stopped && s.heartbeat.acknowledged != 0
		s.heartbeat.mu.Unlock()
		if confirmed {
			// 最后的完整确认与不可逆门禁共同成立才发布Ready，迟到ACK不能重新开放已停止的节点。
			s.mu.Lock()
			if s.admission.closed() || ctx.Err() != nil {
				s.mu.Unlock()
				return ErrOrdinaryNodeStopped
			}
			s.ready = true
			s.mu.Unlock()
			close(ready)
			jobLogger.Info("RedisJob ordinary node ready", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "node_id", s.id, "operation", "ordinary_node")
			return s.ordinaryStartupAdmission(ctx)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.admission.done:
			return ErrOrdinaryNodeStopped
		case <-ticker.C:
		}
	}
}

// ordinaryStartupAdmission 业务作用：每次启动外部动作前后复验节点终态、总预算与已采用的原节点窗口。
// 参数说明：
// - ctx：启动共享预算，不为各Worker登记重置。
// 返回：仍可继续时nil；初次登记前允许尚无窗口，已有窗口耗尽则先永久关门再拒绝。
func (s *ordinaryNodeState) ordinaryStartupAdmission(ctx context.Context) error {
	if s.admission.closed() {
		return ErrOrdinaryNodeStopped
	}
	if err := layoutCallContext(ctx); err != nil {
		return err
	}
	s.registry.mu.Lock()
	err := s.registry.checkLivenessLocked(time.Now())
	s.registry.mu.Unlock()
	return err
}

// reportOrdinaryInflight 业务作用：在无I/O的短锁内更新原心跳意图，使停机期间继续报告DRAINING及实际在途责任。
// 参数说明: 无。
// 返回：不输出日志、不等待Redis；DRAINING不可回到ACTIVE，已停止心跳不被重新开启。
func (s *ordinaryNodeState) reportOrdinaryInflight() {
	s.consumer.mu.Lock()
	inflight := int32(s.consumer.active)
	s.consumer.mu.Unlock()
	h := s.heartbeat
	h.mu.Lock()
	if !h.stopped {
		changed := s.admission.closed() && h.intent != ExecutorDraining
		if s.admission.closed() {
			// 先冻结排干意图再唤醒心跳，不能依赖可能阻塞的状态日志关闭业务准入。
			h.intent, h.explicitDrain = ExecutorDraining, true
		}
		h.inflight = inflight
		if changed {
			select {
			case h.wake <- struct{}{}:
			default:
			}
		}
	}
	h.mu.Unlock()
}

// drainOrdinaryNode 业务作用：先共同关闭消费与维护，再按取消原因通知实际工作，保持排干心跳及原业务续租。
// 参数说明：
// - force：父取消或异常时协作取消实际消费与维护，正常Stop只等待已经受理的阶段。
// 返回：本地保护生效，不执行日志、注销或客户端关闭，不把协作取消解释为业务已退出。
func (s *ordinaryNodeState) drainOrdinaryNode(force bool) {
	s.admission.close()
	s.dispatch.stopDispatchLoop(force)
	s.maintenance.stopMaintenanceLoop(force)
	s.reportOrdinaryInflight()
	s.mu.Lock()
	s.ready = false
	s.mu.Unlock()
}

// runOrdinaryNode 业务作用：独立监督启动预算、原节点窗口、父取消及共同保护，并按真实责任顺序完成停机。
// 参数说明：
// - ctx：显式节点生命期，取消在保护生效后才传递给实际业务。
// 返回：启动、固定子owner与注销的有限错误组合；任何出口都先join控制、消费、维护，再停止心跳并注销，不遗弃阻塞的I/O或日志。
func (s *ordinaryNodeState) runOrdinaryNode(ctx context.Context) (err error) {
	registered, ready := make(chan struct{}), make(chan struct{})
	work, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	// 私有责任标记只沿本节点实际业务链传播，底层未知写入必须在其诊断前关闭其它阶段的新准入。
	work = context.WithValue(work, ordinaryWorkAdmissionKey{}, s.admission)
	hbctx, cancelHeartbeat := context.WithCancel(context.WithoutCancel(ctx))
	heartbeat := s.startOrdinaryChild(hbctx, registered, (&HeartbeatLoop{state: s.heartbeat}).Run)
	dispatch := s.startOrdinaryChild(work, ready, (&DispatchLoop{state: s.dispatch}).Run)
	maintenance := s.startOrdinaryChild(work, ready, (&MaintenanceLoop{state: s.maintenance}).Run)
	startup := s.startOrdinaryControl(ctx, func(callctx context.Context) error {
		return s.ordinaryStartup(callctx, registered, ready)
	})
	var draining *ordinaryNodeCall
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			err = errors.Join(err, ErrOrdinaryNodeUnknown)
		}
		s.drainOrdinaryNode(!completed || ctx.Err() != nil)
		startup.cancel()
		if !completed || ctx.Err() != nil {
			cancelWork()
		}
		// 消费及维护仍可能执行持久命令，必须保留心跳直到启动与两条真实责任链全部退出。
		<-startup.done
		if draining == nil {
			draining = s.startOrdinaryControl(ctx, s.observeOrdinaryDraining)
		}
		<-dispatch.done
		<-maintenance.done
		<-draining.done
		draining.cancel()
		cancelWork()
		startupErr := startup.err
		if ctx.Err() == nil && err == nil && (startupErr == ErrOrdinaryNodeStopped || startupErr == ErrExecutorWithdrawn || startupErr == ErrLayoutContext && startup.ctx.Err() == context.Canceled) {
			startupErr = nil
		}
		err = errors.Join(err, startupErr, dispatch.err, maintenance.err, draining.err)
		// 正常停止等待实际排干回执，避免最后一个已发心跳因主控退出变成未决。
		if err == nil && ctx.Err() == nil {
			err = s.heartbeat.finishAfterDraining(ctx, heartbeat.done)
		} else {
			s.heartbeat.stopHeartbeatLoop()
			<-heartbeat.done
		}
		cancelHeartbeat()
		err = errors.Join(err, heartbeat.err)
		s.mu.Lock()
		s.starting, s.calling, s.cleaning = false, false, true
		touched := s.touched
		s.mu.Unlock()
		if touched {
			// 本节点的所有发布者已经真退出才撤成员；任务未知账本独立保留，不因完整注销清空。
			cleanup := s.startOrdinaryControl(ctx, s.unregisterOrdinaryMetadata)
			<-cleanup.done
			cleanup.cancel()
			err = errors.Join(err, cleanup.err)
		}
		s.mu.Lock()
		s.cleaning, s.calling, s.cleanupAttempted = false, false, touched
		s.mu.Unlock()
	}()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	parentDone, budgetDone, gate := ctx.Done(), startup.ctx.Done(), s.admission.done
	startupDone, dispatchDone, maintenanceDone := startup.done, dispatch.done, maintenance.done
	hbDone := heartbeat.done
	for {
		if startupDone != nil {
			select {
			case <-startupDone:
				startupDone, budgetDone = nil, nil
				s.mu.Lock()
				s.starting, s.calling = false, false
				s.mu.Unlock()
			default:
			}
		}
		if ctx.Err() != nil {
			err = ctx.Err()
			s.drainOrdinaryNode(true)
			startup.cancel()
			cancelWork()
		}
		if startupDone != nil && startup.ctx.Err() == context.DeadlineExceeded {
			// 启动日志与登记都可能阻塞，独立期限必须先关闭所有准入，真实调用继续等待退出。
			err = context.DeadlineExceeded
			s.drainOrdinaryNode(true)
			cancelWork()
			budgetDone = nil
		}
		s.registry.mu.Lock()
		windowErr := s.registry.checkLivenessLocked(time.Now())
		s.registry.mu.Unlock()
		if windowErr != nil {
			s.admission.close()
		}
		if s.admission.closed() {
			s.drainOrdinaryNode(false)
			startup.cancel()
			if startupDone == nil && draining == nil {
				draining = s.startOrdinaryControl(ctx, s.observeOrdinaryDraining)
			}
			if startupDone == nil && dispatchDone == nil && maintenanceDone == nil {
				completed = true
				return err
			}
		}
		s.reportOrdinaryInflight()
		select {
		case <-parentDone:
			parentDone = nil
		case <-gate:
			gate = nil
		case <-budgetDone:
			budgetDone = nil
		case <-startupDone:
			startupDone, budgetDone = nil, nil
			s.mu.Lock()
			s.starting, s.calling = false, false
			s.mu.Unlock()
		case <-dispatchDone:
			dispatchDone = nil
		case <-maintenanceDone:
			maintenanceDone = nil
		case <-hbDone:
			hbDone = nil
		case <-ticker.C:
		}
	}
}
