package napp

import (
	"context"
	"log/slog"
	"sort"
	"strings"

	"nasa/nalog"
)

var serviceShutdownTaskFault nalog.EventGate

// RegisterShutdownTask 业务作用：在UserHook窗口移交一次性业务收尾动作，与静态动作共用原优先级和停机预算。
// 参数说明：
// - task：有限canonical名称、明确优先级及非nil正文，须等待自身派生工作且不关闭组件拥有的资源。
// 返回：登记和日志真实退出后成功；旧窗口、失权、重复或共享256总量超限拒绝，不执行正文。
func (h *ServiceHook) RegisterShutdownTask(task GracefulShutdownTask) (err error) {
	admitted := false
	defer func() {
		if admitted {
			defer h.release()
		}
		observeServiceShutdownTask(err)
	}()
	if err := h.acquire(); err != nil {
		return err
	}
	admitted = true
	if !validInitializerName(task.Name) || task.Run == nil {
		return ErrShutdownTaskPlan
	}
	task.Name = strings.Clone(task.Name)
	id, err := h.registerShutdownTask(task)
	if err == nil {
		applicationLogger.Info("service shutdown task registered", "operation", "service_shutdown_registered", "owner_id", h.application.id, "shutdown_owner_id", h.shutdownTasks.id, "task_id", id)
	}
	return err
}

// registerShutdownTask 业务作用：共同复验窗口、应用及原组资格，保持静态与动态动作的名称和容量一致。
// 参数说明：
// - task：已经校验且冻结的动作。
// 返回：固定登记编号，任一拒绝不覆盖既有动作或结果，不在锁内执行日志及业务代码。
func (h *ServiceHook) registerShutdownTask(task GracefulShutdownTask) (uint64, error) {
	h.application.gate.mu.RLock()
	defer h.application.gate.mu.RUnlock()
	h.mu.Lock()
	defer h.mu.Unlock()
	// 已停止或封口不能追加尚未被停机计划拥有的动作，旧窗口不能恢复业务权威。
	if !h.open || h.application.gate.closed || h.shutdownTasks == nil {
		return 0, ErrServiceHookClosed
	}
	if err := h.ctx.Err(); err != nil {
		return 0, err
	}
	g := h.shutdownTasks
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.entered || g.started {
		return 0, ErrServiceHookClosed
	}
	if len(g.tasks) >= MaxGracefulShutdownTasks {
		return 0, ErrServiceHookCapacity
	}
	for _, existing := range g.tasks {
		if existing.Name == task.Name {
			return 0, ErrShutdownTaskPlan
		}
	}
	id := uint64(len(g.tasks) + 1)
	g.tasks = append(g.tasks, task)
	g.results = append(g.results, GracefulShutdownResult{
		ID:       id,
		Name:     task.Name,
		Priority: task.Priority,
		Outcome:  ShutdownTaskPending,
	})
	return id, nil
}

// freezeRegistration 业务作用：登记全部退出后按优先级冻结任务与结果的共同位置，保留原固定登记身份。
// 参数说明: 无。
// 返回：同优先级保持静态输入及动态受理顺序，排序不复制运行中的任务或扩展容量。
func (g *shutdownTaskGroup) freezeRegistration() {
	g.mu.Lock()
	defer g.mu.Unlock()
	type registration struct {
		task   GracefulShutdownTask
		result GracefulShutdownResult
	}
	ordered := make([]registration, len(g.tasks))
	for index := range g.tasks {
		ordered[index] = registration{
			task:   g.tasks[index],
			result: g.results[index],
		}
	}
	sort.SliceStable(ordered, func(i, j int) bool {
		return ordered[i].task.Priority < ordered[j].task.Priority
	})
	for index, entry := range ordered {
		g.tasks[index] = entry.task
		g.results[index] = entry.result
	}
}

// observeServiceShutdownTask 业务作用：有限记录业务收尾登记拒绝和恢复，不按任意任务名扩展诊断状态。
// 参数说明：
// - err：登记结果的固定分类，不检查或展开业务错误。
// 返回：失权、容量及期限WARN，取消INFO，非法声明ERROR；健康登记报告已抑制数量。
func observeServiceShutdownTask(err error) {
	if err == nil {
		if decision := serviceShutdownTaskFault.Recovery(); decision.Emit {
			applicationLogger.Info("service shutdown task registration recovered", "operation", "service_shutdown_recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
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
	if decision := serviceShutdownTaskFault.Failure(); decision.Emit {
		applicationLogger.Log(context.Background(), level, "service shutdown task registration declined", "operation", "service_shutdown_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
