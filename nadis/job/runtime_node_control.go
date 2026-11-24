package job

import (
	"context"
	"errors"
	"time"
)

// reportRuntimeInflight 业务作用：只按共同域真实Handler数发布观测，关闭后立即冻结永久排干，避免重复计算外层消费流程。
// 参数说明: 无。
// 返回：更新本地心跳意图及唤醒，不访问网络、记录日志或重新开放ACTIVE。
func (s *runtimeNodeState) reportRuntimeInflight() {
	s.domain.mu.Lock()
	inflight := int32(s.domain.active)
	s.domain.mu.Unlock()
	h := s.heartbeat
	h.mu.Lock()
	if !h.stopped {
		changed := s.admission.closed() && h.intent != ExecutorDraining
		if s.admission.closed() {
			// 这是宿主永久停机，候选订阅的迟到确认不得把节点恢复成新的发布者。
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

// drainRuntimeNode 业务作用：先关闭全部新入口，再按取消原因通知各实际工作，持续保留排干心跳与旧业务责任。
// 参数说明：
// - force：父取消、真实失权或异常时协作取消，正常Stop只关闭新的读取与维护。
// 返回：本地保护及心跳意图生效；不输出日志、注销或以取消代替真实退出。
func (s *runtimeNodeState) drainRuntimeNode(force bool) {
	s.admission.close()
	s.reportRuntimeInflight()
	if s.dispatch != nil {
		s.dispatch.stopDispatchLoop(force)
	}
	if s.signals != nil {
		s.signals.stopSignalLoop(force)
	}
	if s.maintenance != nil {
		s.maintenance.stopMaintenanceLoop(force)
	}
	s.mu.Lock()
	s.ready = false
	s.mu.Unlock()
}

// runRuntimeNode 业务作用：以固定启动屏障和子owner监督全部角色，保持心跳直到真实排干，再提交一次独立元数据清理。
// 参数说明：
// - ctx：原节点生命期；工作与心跳分别采用独立协作取消，控制调用继承值但不继承已经发生的取消。
// 返回：各固定阶段的有限错误集合。全部实际启动、业务、心跳及自有订阅退出后才清理原登记，借用资源由宿主控制。
func (s *runtimeNodeState) runRuntimeNode(ctx context.Context) (err error) {
	registered, ready := make(chan struct{}), make(chan struct{})
	work, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	// 原节点标记与子执行器私有runtime标记共同保护整个实际链，未知必须先关门再等待低层诊断。
	work = context.WithValue(work, ordinaryWorkAdmissionKey{}, s.admission)
	hbctx, cancelHeartbeat := context.WithCancel(context.WithoutCancel(ctx))
	heartbeat := s.startRuntimeNodeChild(hbctx, registered, (&HeartbeatLoop{state: s.heartbeat}).Run)
	var dispatchRun, signalRun, maintenanceRun func(context.Context) error
	if s.dispatch != nil {
		dispatchRun = (&DispatchLoop{state: s.dispatch}).Run
	}
	if s.signals != nil {
		signalRun = (&FanoutSignalLoop{state: s.signals}).Run
	}
	if s.maintenance != nil {
		maintenanceRun = (&MaintenanceLoop{state: s.maintenance}).Run
	}
	dispatch := s.startRuntimeNodeChild(work, ready, dispatchRun)
	signals := s.startRuntimeNodeChild(work, ready, signalRun)
	maintenance := s.startRuntimeNodeChild(work, ready, maintenanceRun)
	fanoutControl := s.startRuntimeNodeChild(work, ready, s.runFanoutControl)
	completionControl := s.startRuntimeNodeChild(work, ready, s.runRuntimeCompletionControl)
	recoveryCtx, cancelSubscriptionRecovery := context.WithCancel(work)
	var recoverSubscription func(context.Context) error
	if s.subscriptionPlan != nil {
		recoverSubscription = s.runRuntimeSubscriptionRecovery
	}
	subscriptionRecovery := s.startRuntimeNodeChild(recoveryCtx, ready, recoverSubscription)
	startup := s.startRuntimeNodeCall(ctx, func(callctx context.Context) error {
		return s.runtimeStartup(callctx, registered, ready)
	})
	var draining *runtimeNodeCall
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			s.markRuntimeNodeUnknown()
			err = errors.Join(err, ErrRuntimeNodeUnknown)
		}
		s.drainRuntimeNode(!completed || ctx.Err() != nil || err != nil)
		startup.cancel()
		cancelSubscriptionRecovery()
		if !completed || ctx.Err() != nil || err != nil {
			cancelWork()
		}
		// 先等待可能仍在登记的启动，再等待消费及各维护循环的真实退出；此期间保持 Draining 心跳。
		<-startup.done
		if draining == nil {
			draining = s.startRuntimeNodeCall(ctx, s.observeRuntimeDraining)
		}
		<-dispatch.done
		<-signals.done
		<-maintenance.done
		<-fanoutControl.done
		<-completionControl.done
		<-subscriptionRecovery.done
		<-draining.done
		draining.cancel()
		cancelWork()
		startupErr := startup.err
		if ctx.Err() == nil && err == nil && (startupErr == ErrRuntimeNodeStopped || startupErr == ErrExecutorWithdrawn || startupErr == ErrLayoutContext && startup.ctx.Err() == context.Canceled) {
			startupErr = nil
		}
		err = errors.Join(err, startupErr, dispatch.err, signals.err, maintenance.err, fanoutControl.err, completionControl.err,
			subscriptionRecovery.err, draining.err)
		// 只有全部业务发布者退出才结束心跳。正常停机让已发排干真实返回，失权时先关闭心跳资格。
		if err == nil && ctx.Err() == nil {
			err = s.finishRuntimeNodeHeartbeat(ctx, heartbeat.done)
		} else {
			s.heartbeat.stopHeartbeatLoop()
			<-heartbeat.done
		}
		cancelHeartbeat()
		err = errors.Join(err, heartbeat.err)
		s.mu.Lock()
		s.starting, s.calling, s.cleaning = false, false, true
		cleanupRequired := s.touched || s.subscriptionCleanupPending
		s.mu.Unlock()
		if cleanupRequired {
			// 最后撤销原完整成员集合，任务和心跳未知仍保留各自账本，不通过注销洗掉执行责任。
			cleanup := s.startRuntimeNodeCall(ctx, s.cleanupRuntimeResources)
			<-cleanup.done
			cleanup.cancel()
			err = errors.Join(err, cleanup.err)
		}
		s.mu.Lock()
		s.cleaning, s.calling, s.cleanupAttempted = false, false, cleanupRequired
		s.mu.Unlock()
	}()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	parentDone, budgetDone, gate := ctx.Done(), startup.ctx.Done(), s.admission.done
	startupDone, dispatchDone, signalDone, maintenanceDone := startup.done, dispatch.done, signals.done, maintenance.done
	fanoutControlDone, completionControlDone := fanoutControl.done, completionControl.done
	subscriptionRecoveryDone := subscriptionRecovery.done
	hbDone := heartbeat.done
	parentObserved, budgetObserved, windowObserved := false, false, false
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
		if ctx.Err() != nil && !parentObserved {
			parentObserved = true
			err = errors.Join(err, ctx.Err())
			s.drainRuntimeNode(true)
			startup.cancel()
			cancelWork()
		}
		if startupDone != nil && startup.ctx.Err() == context.DeadlineExceeded && !budgetObserved {
			budgetObserved = true
			// 外部I/O或启动日志不能冻结控制预算，先保护新业务，原调用仍必须实际退出。
			err = errors.Join(err, context.DeadlineExceeded)
			s.drainRuntimeNode(true)
			cancelWork()
			budgetDone = nil
		}
		s.registry.mu.Lock()
		windowErr := s.registry.checkLivenessLocked(time.Now())
		s.registry.mu.Unlock()
		if windowErr != nil && !windowObserved {
			windowObserved = true
			// 旧窗口失权是本主控已经取得的事实，不能在子owner先正常退场时遗漏该失败。
			err = errors.Join(err, windowErr)
			s.admission.close()
		}
		if err != nil || s.admission.failed.Load() || s.admission.unsettled.Load() {
			// 已知失败与任务未知都要求其它角色协作取消；正常Stop只关新门，不走此分支。
			s.drainRuntimeNode(true)
			startup.cancel()
			cancelWork()
		}
		if s.admission.closed() {
			s.drainRuntimeNode(false)
			startup.cancel()
			// 正常排干继续保护既有 Handler，但候选订阅属于新准入，立即通知受管恢复停止。
			cancelSubscriptionRecovery()
			if startupDone == nil && draining == nil {
				draining = s.startRuntimeNodeCall(ctx, s.observeRuntimeDraining)
			}
			if startupDone == nil && dispatchDone == nil && signalDone == nil && maintenanceDone == nil &&
				fanoutControlDone == nil && completionControlDone == nil && subscriptionRecoveryDone == nil {
				completed = true
				return err
			}
		}
		s.reportRuntimeInflight()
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
		case <-signalDone:
			signalDone = nil
		case <-maintenanceDone:
			maintenanceDone = nil
		case <-fanoutControlDone:
			fanoutControlDone = nil
		case <-completionControlDone:
			completionControlDone = nil
		case <-subscriptionRecoveryDone:
			subscriptionRecoveryDone = nil
		case <-hbDone:
			hbDone = nil
		case <-ticker.C:
		}
	}
}

// finishRuntimeNodeHeartbeat 业务作用：在旧业务全部真实退出后让唯一心跳 owner 确认排干并结束。
// 参数说明：
// - ctx：原节点生命期，主动取消仍要求立即撤权并等待实际退出。
// - done：包括心跳调用与最终诊断的原完成通知。
// 返回：心跳 owner 实际退出时成功，期间收到宿主取消则撤权、等待实际退出并交付取消原因。
func (s *runtimeNodeState) finishRuntimeNodeHeartbeat(ctx context.Context, done <-chan struct{}) error {
	h := s.heartbeat
	h.mu.Lock()
	// 主控在没有在途命令时收取结束通知，避免在真实 EVAL 发送期间把正常停机变成未知。
	h.finishDraining = true
	select {
	case h.wake <- struct{}{}:
	default:
	}
	h.mu.Unlock()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		h.stopHeartbeatLoop()
		<-done
		return ctx.Err()
	}
}
