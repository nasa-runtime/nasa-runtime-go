package napp

import (
	"context"
	"errors"
	"log/slog"
)

// startServiceTasks 业务作用：在全部组件启动后构造Hosted正文并一次登记整组责任，正文等待本组及应用的共同启动许可。
// 参数说明：
// - ctx：所属应用的构造与准入预算，不作为任务永久生命周期。
// 返回：有界启动登记成功；重复或已停止拒绝，工厂观测留在原启动栈，组激活观测由受管调用承担。
func (s *TaskSupervisor) startServiceTasks(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return ErrClosed
	}
	if s.started {
		s.mu.Unlock()
		return ErrStarted
	}
	s.mu.Unlock()
	if err := s.constructInitializerTasks(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return ErrClosed
	}
	// 先预约全部正文及激活责任，再启动goroutine，快速退出不能使未启动的同组任务被遗漏。
	s.started = true
	s.activating = true
	s.remaining = len(s.tasks)
	s.mu.Unlock()
	for index := range s.tasks {
		go s.runServiceTask(index)
	}
	go s.activateServiceTasks()
	return nil
}

// activateServiceTasks 业务作用：完成本组启动观测后释放任务许可，观测异常时先停止整组及应用。
// 参数说明: 无。
// 返回：任务仍须等待Application Gate；取消或异常不会交付半完成的组许可，激活责任退出后才能整体排干。
func (s *TaskSupervisor) activateServiceTasks() {
	normal := false
	defer func() {
		_ = recover()
		defer func() {
			s.mu.Lock()
			s.activating = false
			s.mu.Unlock()
			s.finishServiceTasks()
		}()
		if !normal {
			// 激活观测丢失意味着本组没有取得完整启动资格，不能在共享门禁已开放后继续执行正文。
			s.mu.Lock()
			s.failed = true
			s.observationFailed = true
			s.stopped = true
			s.mu.Unlock()
			s.cancel()
			s.notifyTaskFailure(ErrTaskObservation)
		}
	}()
	applicationLogger.Info("service task group started", "operation", "service_tasks_start", "task_owner_id", s.id, "tasks", len(s.tasks))
	close(s.released)
	normal = true
}

// runServiceTask 业务作用：让固定正文经过完整启动屏障和共享准入，持有责任直到其defer及报告真正结束。
// 参数说明：
// - index：启动前固定的有界任务位置，不接受动态业务身份。
// 返回：所有后台退出都进入统一结局，panic正文不保留，Goexit不能跳过责任归还。
func (s *TaskSupervisor) runServiceTask(index int) {
	normal := false
	var err error
	defer func() {
		panicked := recover() != nil
		s.completeServiceTask(index, normal, panicked, err)
	}()
	select {
	case <-s.ctx.Done():
		normal = true
		return
	case <-s.released:
	}
	name := s.tasks[index].Name
	startupTransport := name == serviceGRPCName && s.startupGRPC || name == serviceGRPCRegistrationName && s.startupGRPCRegistration
	activation := s.application.gate.Activation()
	if startupTransport {
		// 只唤醒构造时登记的框架监听与注册监督，用户任务继续等待共享业务开闸。
		activation = s.application.gate.listening
	}
	select {
	case <-s.ctx.Done():
		normal = true
		return
	case <-activation:
	}
	err = s.application.gate.admit(startupTransport, func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.stopped {
			return ErrClosed
		}
		s.results[index].Started = true
		s.results[index].Outcome = TaskRunning
		return nil
	})
	if err != nil {
		normal = true
		return
	}
	err = s.tasks[index].Run(s.ctx)
	normal = true
}

// completeServiceTask 业务作用：裁决真实正文结局，关键提前退出先保护应用，报告结束后才归还任务责任。
// 参数说明：
// - index：本次执行的固定任务位置。
// - normal：正文或屏障等待是否正常返回。
// - panicked：运行时是否捕获到panic，不保留其内容。
// - err：正常正文的原始错误，仅交给宿主结果观察和应用首因。
// 返回：任务结局保持独立；后台任务失败不升级为应用失败，观测异常仍完成计数与退役。
func (s *TaskSupervisor) completeServiceTask(index int, normal, panicked bool, err error) {
	observed := false
	defer func() {
		_ = recover()
		s.mu.Lock()
		result := &s.results[index]
		if !observed {
			result.ObservationFailed = true
			result.Err = errors.Join(result.Err, ErrTaskObservation)
			s.observationFailed = true
		}
		result.Finished = true
		s.remaining--
		s.mu.Unlock()
		s.finishServiceTasks()
	}()
	// 应用先关闭共享准入再逐个停止组件；停机日志尚在执行时，任务退出也必须按已经停止的事实裁决。
	s.application.gate.mu.RLock()
	s.mu.Lock()
	result := &s.results[index]
	stopping := s.stopped || s.application.gate.closed
	switch {
	case !result.Started:
		result.Outcome = TaskCanceled
	case panicked:
		result.Outcome = TaskPanicked
		result.Err = ErrManagedTaskPanic
	case !normal:
		result.Outcome = TaskExited
		result.Err = ErrManagedTaskExit
	case stopping && err == context.Canceled:
		result.Outcome = TaskCanceled
	case err != nil:
		result.Outcome = TaskFailed
		result.Err = err
	default:
		result.Outcome = TaskCompleted
	}
	critical := result.Started && result.Role == CriticalTask && !stopping
	if critical {
		// Critical在运行期正常返回也已失去常驻职责；先阻止其它待准入任务，再在锁外撤销应用资格和观测。
		result.CriticalFailure = true
		result.Err = errors.Join(ErrCriticalTaskExit, result.Err)
		s.failed = true
		s.stopped = true
	}
	completed := *result
	s.mu.Unlock()
	s.application.gate.mu.RUnlock()
	reported := true
	if critical {
		s.cancel()
		reported = s.notifyTaskFailure(completed.Err)
	}
	level := slog.LevelInfo
	if completed.Err != nil {
		level = slog.LevelError
	}
	applicationLogger.Log(context.Background(), level, "service task completed", "operation", "service_task_complete", "task_owner_id", s.id, "task_id", completed.ID, "role", uint8(completed.Role), "outcome", string(completed.Outcome), "critical_failure", critical)
	observed = reported
}

// notifyTaskFailure 业务作用：把关键退出移交应用持续关闭责任，失败观测异常也不能漏掉收尾登记。
// 参数说明：
// - cause：已固定的关键失败，原始错误只进入有界应用错误历史，不进入日志正文。
// 返回：完整报告为true；异常为false或保留Goexit，先确保应用停止已登记，再由调用者的完成边界接管。
func (s *TaskSupervisor) notifyTaskFailure(cause error) (reported bool) {
	defer func() {
		_ = recover()
		s.application.beginStop()
	}()
	s.application.Fail(cause)
	return true
}
