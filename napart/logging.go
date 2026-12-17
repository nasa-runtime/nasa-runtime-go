package napart

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"

	"nasa/nabudget"
	"nasa/nalog"
)

var partitionSequence atomic.Uint64
var partitionLogger = nalog.For("napart")
var runnerConfigFault nalog.EventGate

// observeRunnerConfig 业务作用：记录执行域创建失败与后续有效配置，避免无效配置循环刷屏。
// 参数说明：
// - valid：固定容量校验是否通过。
// 返回：无返回值；不输出原始配置或创建额外后台责任。
func observeRunnerConfig(valid bool) {
	if valid {
		if decision := runnerConfigFault.Recovery(); decision.Emit {
			partitionLogger.Info("runner configuration accepted", "operation", "configure", "result", "recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := runnerConfigFault.Failure(); decision.Emit {
		partitionLogger.Warn("runner configuration rejected", "operation", "configure", "reason", "invalid_capacity", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observeSubmission 业务作用：在准入锁外记录容量或状态拒绝，并观察恢复受理的事实。
// 参数说明：
// - err：本次受理结果，不包含待执行正文的结果。
// 返回：无返回值；固定类别分别限频，不按路由 key 建立索引，也不输出路由键。
func (r *Runner) observeSubmission(err error) {
	if err == nil {
		for _, index := range []int{0, 3} {
			if decision := r.rejections[index].Recovery(); decision.Emit {
				r.logger.Info("runner admission resumed",
					"operation", "submit",
					"reason", "accepted_after_rejection",
					"suppressed", decision.Suppressed,
					"event_sequence", decision.Sequence,
				)
			}
		}
		return
	}
	index, reason := 3, "shared_admission_rejected"
	switch {
	case errors.Is(err, context.Canceled):
		return
	case errors.Is(err, context.DeadlineExceeded):
		index, reason = 2, "deadline_before_admission"
	case errors.Is(err, ErrInvalid):
		index, reason = 2, "invalid_submission"
	case errors.Is(err, ErrClosed), errors.Is(err, nabudget.ErrClosed):
		index, reason = 1, "admission_closed"
	case errors.Is(err, ErrTypeFull):
		index, reason = 0, "type_queue_full"
	case errors.Is(err, ErrTypeLimit):
		index, reason = 2, "type_limit"
	case errors.Is(err, ErrOrdering):
		index, reason = 2, "ordering_conflict"
	case errors.Is(err, nabudget.ErrFull):
		index, reason = 0, "capacity_exhausted"
	}
	decision := r.rejections[index].Failure()
	if decision.Emit {
		state := r.Snapshot()
		r.logger.Warn("runner submission rejected",
			"operation", "submit",
			"reason", reason,
			"pending", state.Pending,
			"capacity", state.Capacity,
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
}

// observeTask 业务作用：为每个失败终态记录可关联的任务身份，不暴露原始错误或 panic 值。
// 参数说明：
// - task：已发布结果且归还执行额度的任务。
// - outcome：实际正文或未执行终态。
// 返回：无返回值；普通取消为 INFO，超时为 WARN，业务失败、panic 和异常退出为 ERROR。
func (r *Runner) observeTask(task *runnerTask, outcome Outcome) {
	if outcome.Err == nil {
		return
	}
	level, reason := nalog.LevelError, "execution_failed"
	var panicError *PanicError
	switch {
	case errors.As(outcome.Err, &panicError):
		reason = "task_panicked"
	case errors.Is(outcome.Err, ErrWorkerExited):
		reason = "worker_exited"
	case errors.Is(outcome.Err, context.Canceled):
		level, reason = nalog.LevelInfo, "canceled"
	case errors.Is(outcome.Err, context.DeadlineExceeded):
		level, reason = nalog.LevelWarn, "deadline_exceeded"
	}
	r.logger.Log(context.Background(), slog.Level(level), "runner task ended with failure",
		"operation", "task_complete",
		"task_id", task.receipt.id,
		"partition", task.slot,
		"started", !outcome.Started.IsZero(),
		"reason", reason,
	)
}

// observeRunnerWait 业务作用：记录关闭观察期限耗尽及其尚未退出的真实任务数。
// 参数说明：
// - err：本次等待取消或超时原因。
// 返回：无返回值；重复观察限频，完成摘要在 worker 全部退出后产生。
func (r *Runner) observeRunnerWait(err error) {
	decision := r.waitFault.Failure()
	if decision.Emit {
		state := r.Snapshot()
		reason := "canceled"
		if errors.Is(err, context.DeadlineExceeded) {
			reason = "deadline_exceeded"
		}
		r.logger.Warn("runner shutdown wait expired",
			"operation", "shutdown_wait",
			"reason", reason,
			"pending", state.Pending,
			"running", state.Running,
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
}
