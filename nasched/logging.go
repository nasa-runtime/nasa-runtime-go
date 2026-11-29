package nasched

import (
	"context"
	"errors"
	"sync/atomic"

	"nasa/nalog"
)

var schedulerSequence atomic.Uint64
var schedulerLogger = nalog.For("nasched")
var schedulerConfigFault nalog.EventGate

// observeSchedulerConfig 业务作用：对执行域或注册容量配置的重复拒绝和后续恢复限频。
// 参数说明：
// - valid：本次配置是否通过校验。
// 返回：无返回值；仅记录有限分类，不输出输入配置或创建后台工作。
func observeSchedulerConfig(valid bool) {
	if valid {
		if decision := schedulerConfigFault.Recovery(); decision.Emit {
			schedulerLogger.Info("scheduler configuration accepted", "operation", "configure", "result", "recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := schedulerConfigFault.Failure(); decision.Emit {
		schedulerLogger.Warn("scheduler configuration rejected", "operation", "configure", "reason", "invalid_configuration", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observeRegistration 业务作用：记录注册阶段的拒绝与恢复，不按任意失败名称建立历史表。
// 参数说明：
// - reason：固定拒绝原因；空串表示注册成功。
// 返回：无返回值；调用前已释放注册锁，用户名称和表达式不进入日志。
func (s *Scheduler) observeRegistration(reason string) {
	if reason == "" {
		if decision := s.registerFault.Recovery(); decision.Emit {
			s.logger.Info("scheduler registration resumed", "operation", "register", "result", "recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := s.registerFault.Failure(); decision.Emit {
		s.logger.Warn("scheduler registration rejected", "operation", "register", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observeTrigger 业务作用：按已冻结任务的固定原因记录触发容量拒绝与恢复。
// 参数说明：
// - task：已登记的有限计划，包含独立的固定类别限频状态。
// - index：非负值为拒绝类别；负值表示实际受理成功。
// - reason：有限拒绝分类，不包含业务 key、错误或正文。
// 返回：无返回值；停止不能被描述为恢复，容量恢复仅在 Runner 实际受理后记录。
func (s *Scheduler) observeTrigger(task *managedTask, index int, reason string) {
	if index < 0 {
		for _, gate := range []*nalog.EventGate{&task.rejections[0], &task.rejections[1]} {
			if decision := gate.Recovery(); decision.Emit {
				s.logger.Info("scheduler trigger admission resumed", "operation", "trigger", "task_id", task.stats.TaskID, "result", "recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		return
	}
	if decision := task.rejections[index].Failure(); decision.Emit {
		s.logger.Warn("scheduler trigger skipped", "operation", "trigger", "task_id", task.stats.TaskID, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observeWait 业务作用：记录有限等待结束时仍由调度器持有的提交和结果观察责任。
// 参数说明：
// - err：本次等待的取消或期限错误。
// 返回：无返回值；固定来源限频，未退出任务继续计费，不展开错误正文。
func (s *Scheduler) observeWait(err error) {
	if decision := s.waitFault.Failure(); decision.Emit {
		s.mu.Lock()
		pending := s.active
		s.mu.Unlock()
		reason := "canceled"
		if errors.Is(err, context.DeadlineExceeded) {
			reason = "deadline_exceeded"
		}
		s.logger.Warn("scheduler wait expired", "operation", "shutdown_wait", "reason", reason, "pending", pending, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// completeManaged 业务作用：在所有触发循环与结果观察真实结束后发布本 owner 的完成事实。
// 参数说明: 无。
// 返回：无返回值；终态日志返回后才开放 done，外部 Runner 的生命周期不变。
func (s *Scheduler) completeManaged() {
	s.mu.Lock()
	stopped := s.stopped
	count := len(s.tasks)
	var accepted, rejected, completed, failed, triggerSuppressed, claimSuppressed, sweepSuppressed uint64
	for _, task := range s.tasks {
		accepted += task.stats.Accepted
		rejected += task.stats.Rejected
		completed += task.stats.Completed
		failed += task.stats.Failed
		for index := range task.rejections {
			triggerSuppressed += task.rejections[index].Snapshot().Suppressed
		}
		claimSuppressed += task.claimFault.Snapshot().Suppressed
		sweepSuppressed += task.sweepFault.Snapshot().Suppressed
	}
	s.mu.Unlock()
	// 一次性或禁用计划可能自然结束；完成事件不能冒充已调用停止或外部执行器已关闭。
	s.logger.Info("scheduler work completed", "operation", "work_complete", "admission_stopped", stopped,
		"registered", count, "accepted", accepted, "rejected", rejected, "completed", completed, "failed", failed,
		"trigger_suppressed", triggerSuppressed, "wait_suppressed", s.waitFault.Snapshot().Suppressed,
		"claim_suppressed", claimSuppressed, "sweep_suppressed", sweepSuppressed,
		"register_suppressed", s.registerFault.Snapshot().Suppressed, "start_suppressed", s.startFault.Snapshot().Suppressed,
	)
	close(s.done)
}
