package napp

import "context"

// Run 业务作用：同步执行唯一启动栈，持续等待停止意图，并在真实启动退出后观察任务与资源收尾。
// 参数说明：
// - ctx：服务寿命的协作取消来源，取消视为显式正常停止，不代替独立StartupTimeout。
// 返回：首次停止、退出码和独立收尾事实；panic保留固定失败，Goexit仍执行收尾但无法返回该调用者。
func (r *ServiceRunner) Run(ctx context.Context) (report ServiceReport, err error) {
	if r == nil || r.application == nil || ctx == nil {
		observeServiceCall(1, ErrServicePlan)
		return ServiceReport{ExitCode: -1}, ErrServicePlan
	}
	r.mu.Lock()
	if r.claimed {
		r.mu.Unlock()
		observeServiceCall(1, ErrStarted)
		return r.Snapshot(), ErrStarted
	}
	r.claimed = true
	r.mu.Unlock()
	normal, launched := false, false
	var cancel, cancelStartup context.CancelFunc
	defer func() {
		abnormal := recover()
		defer func() {
			report = r.Snapshot()
			err = serviceResultError(report, err)
		}()
		defer r.finishServiceRun()
		defer func() {
			err = r.closeServiceResources(r.application.shutdownContext(), false)
		}()
		if !normal {
			cause := ErrServiceExit
			if abnormal != nil {
				cause = ErrServicePanic
			}
			r.mu.Lock()
			r.observationFailed = true
			started := r.started
			r.mu.Unlock()
			reason := StopStartupFailure
			if started {
				reason = StopCriticalFailure
			}
			// 异常首因先于主动取消登记，避免控制任务把内部清理取消误判为正常停止。
			r.application.recordFailure(cause)
			r.application.beginStopReason(reason, cause)
		}
		if cancelStartup != nil {
			cancelStartup()
		}
		if cancel != nil {
			cancel()
		}
		if !launched {
			close(r.controlDone)
		}
	}()
	running, release := context.WithCancel(ctx)
	cancel = release
	// 父取消由控制任务先登记正常停止，再取消应用内部启动；直接继承会让启动栈抢先误记为启动失败。
	startup, releaseStartup := context.WithTimeout(context.WithoutCancel(running), r.options.StartupTimeout)
	cancelStartup = releaseStartup
	launched = true
	go r.controlService(running, startup)
	if running.Err() != nil {
		r.stopOnLifetimeCancellation()
	}
	observeServiceCall(1, nil)
	applicationLogger.Info("service runner started", "operation", "service_run_start", "owner_id", r.application.id)
	if r.application.Snapshot().StopReason == StopNone {
		if startErr := r.startServiceResources(startup); startErr != nil {
			if r.application.Snapshot().StopReason == StopNone {
				r.application.recordFailure(startErr)
				r.application.beginStopReason(StopStartupFailure, startErr)
			}
			normal = true
			return
		}
		cancelStartup()
		applicationLogger.Info("service startup completed", "operation", "service_startup_complete", "owner_id", r.application.id, "ready", r.application.IsReady())
	}
	<-r.application.Stopping()
	normal = true
	return
}

// startServiceResources 业务作用：保留同步启动及其defer责任，只有实际退出后才补齐异常路径的启动屏障。
// 参数说明：
// - ctx：全阶段共享启动预算，超时不会强制终止回调。
// 返回：原启动结果；异常继续交给Run，后台清理不能越过尚未退出的启动栈。
func (r *ServiceRunner) startServiceResources(ctx context.Context) error {
	defer func() {
		r.application.mu.Lock()
		select {
		case <-r.application.startupDone:
		default:
			close(r.application.startupDone)
		}
		r.application.mu.Unlock()
		r.mu.Lock()
		r.startupReturned = true
		close(r.startupDone)
		r.mu.Unlock()
	}()
	err := r.application.Start(ctx)
	// 控制任务可能尚未获得调度，启动输出耗尽期限时仍须在交付启动成功前复验。
	if err == nil && ctx.Err() == context.DeadlineExceeded {
		err = context.DeadlineExceeded
		r.application.beginStartupDeadline(err)
	}
	if err == nil {
		r.mu.Lock()
		r.started = true
		r.mu.Unlock()
	}
	return err
}

// controlService 业务作用：独立于启动栈观察父取消和启动期限，输出堵塞时仍先撤销应用准入。
// 参数说明：
// - running：标准派生的服务寿命context，取消代表宿主停止。
// - startup：启动预算，实际启动栈返回后不再触发启动失败。
// 返回：首次停止后结束；异常保留固定失败和真实控制任务责任，不遗失应用收尾。
func (r *ServiceRunner) controlService(running, startup context.Context) {
	normal := false
	defer close(r.controlDone)
	defer func() {
		_ = recover()
		if !normal {
			r.mu.Lock()
			r.observationFailed = true
			r.mu.Unlock()
			r.application.recordFailure(ErrServiceObservation)
			r.application.beginStopReason(StopCriticalFailure, ErrServiceObservation)
		}
	}()
	deadline, completed := startup.Done(), r.startupDone
	for {
		select {
		case <-running.Done():
			r.stopOnLifetimeCancellation()
			normal = true
			return
		case <-r.application.Stopping():
			normal = true
			return
		case <-completed:
			deadline, completed = nil, nil
		case <-deadline:
			r.mu.Lock()
			returned := r.startupReturned
			r.mu.Unlock()
			deadline = nil
			if !returned && startup.Err() == context.DeadlineExceeded && running.Err() == nil {
				// 期限先撤权再记录，实际回调继续占有启动屏障及依赖，不能以取消替代排干。
				r.application.beginStartupDeadline(context.DeadlineExceeded)
				applicationLogger.Error("service startup deadline reached", "operation", "service_startup_deadline", "owner_id", r.application.id)
				normal = true
				return
			}
		}
	}
}

// stopOnLifetimeCancellation 业务作用：把服务寿命的取消登记为首次停止意图，防止内部收尾重复关闭资源。
// 参数说明: 无。
// 返回：首次取消撤销准入并启动收尾；已有停止意图时只保留原尝试及其结果。
func (r *ServiceRunner) stopOnLifetimeCancellation() {
	app := r.application
	app.stopControl.Lock()
	defer app.stopControl.Unlock()
	// 取消通知可能晚于首次 Close 失败。与首次停止共用控制锁，只有宿主再次显式请求才能重试。
	select {
	case <-app.stopRequested:
		return
	default:
		app.beginStopLocked(StopRequested, nil, SignalNone)
	}
}

// finishServiceRun 业务作用：在原控制任务及本次资源观察结束后输出终态，再归还运行调用责任。
// 参数说明: 无。
// 返回：runDone晚于全部本次同步输出；它不代替ResourcesClosed，输出异常另记观察失败。
func (r *ServiceRunner) finishServiceRun() {
	observed := false
	defer func() {
		_ = recover()
		r.mu.Lock()
		if !observed {
			r.observationFailed = true
		}
		r.runFinished = true
		close(r.runDone)
		r.mu.Unlock()
	}()
	<-r.controlDone
	state := r.Snapshot()
	if state.ExitCode == 0 && !state.ObservationFailed {
		applicationLogger.Info("service run completed", "operation", "service_run_complete", "owner_id", state.OwnerID, "stop_reason", string(state.StopReason), "resources_closed", state.ResourcesClosed)
	} else {
		applicationLogger.Error("service run completed with failure", "operation", "service_run_complete", "owner_id", state.OwnerID, "stop_reason", string(state.StopReason), "resources_closed", state.ResourcesClosed)
	}
	observed = true
}
