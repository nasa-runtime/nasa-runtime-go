package napp

import (
	"context"
	"log/slog"
	"strings"

	"nasa/nalog"
)

var serviceTaskRegistrationFault nalog.EventGate

// RegisterTask 业务作用：在有限UserHook窗口暂存受管正文，全部启动屏障通过之前不授予执行资格。
// 参数说明：
// - task：明确Critical或Background角色及非nil正文，名称与静态、Hosted任务全局唯一，总量共256。
// 返回：固定声明及同步日志结束后成功；停止、旧窗口、非法或容量拒绝不执行正文，不创建独立执行域。
func (h *ServiceHook) RegisterTask(task ManagedTask) (err error) {
	admitted := false
	defer func() {
		if admitted {
			defer h.release()
		}
		observeServiceTaskRegistration(err)
	}()
	if err := h.acquire(); err != nil {
		return err
	}
	admitted = true
	if !validResourceName(task.Name) || (task.Role != CriticalTask && task.Role != BackgroundTask) || task.Run == nil {
		return ErrTaskPlan
	}
	task.Name = strings.Clone(task.Name)
	id, err := h.registerTask(task)
	if err == nil {
		applicationLogger.Info("service task registered", "operation", "service_task_registered", "owner_id", h.application.id, "task_owner_id", h.plan.supervisor.id, "task_id", id)
	}
	return err
}

// registerTask 业务作用：同时复验窗口、全局停止及原监督器资格，原子扩展唯一任务集合。
// 参数说明：
// - task：已经冻结名称且通过基本校验的正文声明。
// 返回：原集合内固定任务编号；失权、重名或容量拒绝不改变任何任务或结果，不输出日志。
func (h *ServiceHook) registerTask(task ManagedTask) (uint64, error) {
	h.application.gate.mu.RLock()
	defer h.application.gate.mu.RUnlock()
	h.mu.Lock()
	defer h.mu.Unlock()
	// 失去窗口或应用权威后，不能借现有登记对象扩展已经停止的执行责任。
	if !h.open || h.application.gate.closed || h.plan.supervisor == nil {
		return 0, ErrServiceHookClosed
	}
	if err := h.ctx.Err(); err != nil {
		return 0, err
	}
	s := h.plan.supervisor
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started || s.stopped {
		return 0, ErrServiceHookClosed
	}
	if len(s.tasks) >= MaxManagedTasks {
		return 0, ErrServiceHookCapacity
	}
	for _, existing := range s.tasks {
		if existing.Name == task.Name {
			return 0, ErrTaskPlan
		}
	}
	id := uint64(len(s.tasks) + 1)
	// 正文、占用名额和Pending结果同时保存，不能让后续屏障或快照看到半份任务。
	s.tasks = append(s.tasks, task)
	s.factories = append(s.factories, nil)
	s.results = append(s.results, ManagedTaskResult{
		ID:      id,
		Name:    task.Name,
		Role:    task.Role,
		Outcome: TaskPending,
	})
	return id, nil
}

// observeServiceTaskRegistration 业务作用：用固定来源有限报告任务登记拒绝和恢复，不展开任务名称或闭包。
// 参数说明：
// - err：窗口、声明或容量裁决，不调用用户错误方法。
// 返回：失权、容量或期限WARN，取消INFO，非法声明ERROR，后续成功报告抑制恢复。
func observeServiceTaskRegistration(err error) {
	if err == nil {
		if decision := serviceTaskRegistrationFault.Recovery(); decision.Emit {
			applicationLogger.Info("service task registration recovered", "operation", "service_task_recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	level, reason := slog.LevelError, "invalid"
	switch err {
	case ErrServiceHookClosed:
		level, reason = slog.LevelWarn, "registration_closed"
	case ErrServiceHookCapacity:
		level, reason = slog.LevelWarn, "capacity"
	case context.Canceled:
		level, reason = slog.LevelInfo, "canceled"
	case context.DeadlineExceeded:
		level, reason = slog.LevelWarn, "deadline_exceeded"
	}
	if decision := serviceTaskRegistrationFault.Failure(); decision.Emit {
		applicationLogger.Log(context.Background(), level, "service task registration declined", "operation", "service_task_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
