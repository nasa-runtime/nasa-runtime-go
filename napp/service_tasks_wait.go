package napp

import (
	"context"
	"errors"
)

// stopServiceTasks 业务作用：由应用停机阶段撤销尚未进入的正文并取消既有任务预算，不抢占实际执行。
// 参数说明: 无。
// 返回：无同步I/O，已经登记的正文及日志仍持有依赖；尚未启动的集合也形成明确取消终态。
func (s *TaskSupervisor) stopServiceTasks() {
	s.mu.Lock()
	s.stopped = true
	if !s.started {
		for index := range s.results {
			if !s.results[index].FactoryFailed {
				s.results[index].Outcome = TaskCanceled
			}
			s.results[index].Finished = true
		}
	}
	dormant := !s.started && !s.finalizing
	s.mu.Unlock()
	s.cancel()
	if dormant {
		// 生命周期回调保持无I/O；唯一终态观测仍在Drain等待的真实组责任内。
		go s.finishServiceTasks()
	}
}

// finishServiceTasks 业务作用：在全部正文、故障报告和激活责任结束后完成唯一终态观测。
// 参数说明: 无。
// 返回：Closed及done晚于同步日志；日志异常保留固定观察失败，不重新执行或伪造尚未结束的任务。
func (s *TaskSupervisor) finishServiceTasks() {
	s.mu.Lock()
	if s.activating || s.remaining != 0 || s.finalizing || (!s.started && !s.stopped) {
		s.mu.Unlock()
		return
	}
	s.finalizing = true
	failed := s.failed
	s.mu.Unlock()
	observed := false
	defer func() {
		_ = recover()
		s.mu.Lock()
		if !observed {
			s.observationFailed = true
		}
		s.closed = true
		close(s.done)
		s.mu.Unlock()
	}()
	applicationLogger.Info("service task group completed", "operation", "service_tasks_complete", "task_owner_id", s.id, "tasks", len(s.tasks), "failed", failed)
	observed = true
}

// drainServiceTasks 业务作用：向应用证明任务和日志已真实结束，使原依赖可以安全关闭。
// 参数说明：
// - ctx：本次排干观察预算，不能截断任务正文或终态日志。
// 返回：真实排干后nil，业务结局另在任务结果及应用首因中保留；未排干不能用已记录失败代替退出证明。
func (s *TaskSupervisor) drainServiceTasks(ctx context.Context) error {
	return waitConfigRequestCompletion(ctx, s.done, func() error {
		return nil
	})
}

// Wait 业务作用：观察启动前冻结的任务集合的真实完成和有界业务错误，不关闭应用资源或发出新的停止请求。
// 参数说明：
// - ctx：当前等待期限，取消不取消受管任务。
// 返回：真实完成后返回最多256项任务错误及观察失败标记；尚未开始且未停止返回ErrNotReady，应用资源关闭仍观察Application。
func (s *TaskSupervisor) Wait(ctx context.Context) error {
	if ctx == nil || s == nil || s.done == nil {
		observeTaskWait(ErrTaskPlan)
		return ErrTaskPlan
	}
	s.mu.Lock()
	ready := s.started || s.stopped
	s.mu.Unlock()
	if !ready {
		observeTaskWait(ErrNotReady)
		return ErrNotReady
	}
	err := waitConfigRequestCompletion(ctx, s.done, func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		failures := make([]error, 0, len(s.results)+1)
		for _, result := range s.results {
			if result.Err != nil {
				failures = append(failures, result.Err)
			}
		}
		if s.observationFailed {
			failures = append(failures, ErrTaskObservation)
		}
		return errors.Join(failures...)
	})
	observeTaskWait(err)
	return err
}
