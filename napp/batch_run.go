package napp

import (
	"context"
	"errors"
)

// Run 业务作用：同步执行一次资源准备和有限正文，实际defer结束后再排干资源；等待超时不制造替代工作。
// 参数说明：
// - ctx：准备与正文的协作取消来源；Shutdown另外撤销共享准入，正文必须自行遵守ctx并等待派生操作。
// 返回：独立报告及业务、观察或生命周期错误；panic转固定失败，Goexit完成收尾责任但不能返回此调用者。
func (b *Batch) Run(ctx context.Context) (report BatchReport, err error) {
	if b == nil || b.application == nil || ctx == nil {
		observeBatchCall(1, ErrBatchPlan)
		return BatchReport{}, ErrBatchPlan
	}
	b.mu.Lock()
	if b.claimed {
		b.mu.Unlock()
		observeBatchCall(1, ErrStarted)
		return b.Snapshot(), ErrStarted
	}
	b.claimed = true
	b.outcome = BatchRunning
	b.mu.Unlock()
	normal := false
	defer func() {
		abnormal := recover()
		if !normal {
			b.mu.Lock()
			b.outcome, b.primary = BatchExited, ErrBatchExit
			if abnormal != nil {
				b.outcome, b.primary = BatchPanicked, ErrBatchPanic
			}
			b.mu.Unlock()
		}
		// 各独立defer保留后续责任，前一条同步日志异常不能跳过资源关闭或最终通知。
		defer func() {
			report = b.Snapshot()
			err = batchResultError(report, err)
		}()
		defer b.finishBatchRun()
		defer func() {
			err = b.closeBatchResources(b.application.shutdownContext(), false)
		}()
		b.finishBatchWork()
	}()
	running, cancel := context.WithCancel(ctx)
	defer cancel()
	b.mu.Lock()
	b.cancel = cancel
	stopped := b.stopped
	b.mu.Unlock()
	if stopped {
		cancel()
	}
	observeBatchCall(1, nil)
	applicationLogger.Info("batch started", "operation", "batch_start", "owner_id", b.application.id)
	err = b.startBatchResources(running)
	if err != nil {
		b.mu.Lock()
		b.outcome, b.primary = BatchStartupFailed, err
		b.mu.Unlock()
		normal = true
		return
	}
	// 启动观测可能消耗剩余预算，正文前复验取消；登记与关闭共享门禁线性化，Drain只等真正受理的正文。
	err = running.Err()
	if err == nil {
		err = b.application.gate.Admit(func() error {
			b.mu.Lock()
			defer b.mu.Unlock()
			if b.stopped {
				return ErrClosed
			}
			b.workStarted = true
			return nil
		})
	}
	if err == nil {
		err = b.workload(running, b.scope)
	}
	b.mu.Lock()
	b.primary = err
	b.outcome = BatchCompleted
	if err != nil {
		b.outcome = BatchFailed
		if err == context.Canceled || err == context.DeadlineExceeded {
			b.outcome = BatchCanceled
		}
	}
	b.mu.Unlock()
	normal = true
	return
}

// startBatchResources 业务作用：使用独立启动预算，经过全应用准备屏障后再向本代通知队列交付消费权。
// 参数说明：
// - ctx：正文所属取消来源，启动结束不会取消正文预算。
// 返回：全部准备及原通知启动结果；异常传播给Run，正文尚未开始。
func (b *Batch) startBatchResources(ctx context.Context) error {
	startup, cancel := context.WithTimeout(ctx, b.options.StartupTimeout)
	defer cancel()
	defer func() {
		b.application.mu.Lock()
		select {
		case <-b.application.startupDone:
		default:
			close(b.application.startupDone)
		}
		b.application.mu.Unlock()
	}()
	if err := b.application.Start(startup); err != nil {
		return err
	}
	if b.notifications == nil {
		return nil
	}
	// 等全部资源准备成功才领取原消费者，准备失败的消息只能由关闭链清除。
	_, err := b.notifications.startDispatcher(startup, ctx)
	return err
}

// finishBatchWork 业务作用：在真实正文及其defer退出后完成业务终态观察，再授予资源排干资格。
// 参数说明: 无。
// 返回：workDone晚于同步日志；观察异常独立记录，不改写已经确定的业务首因。
func (b *Batch) finishBatchWork() {
	observed := false
	defer func() {
		_ = recover()
		b.mu.Lock()
		if !observed {
			b.observationFailed = true
		}
		b.workFinished = true
		close(b.workDone)
		b.mu.Unlock()
	}()
	b.mu.Lock()
	outcome := b.outcome
	if b.interrupted != SignalNone {
		outcome = BatchCanceled
	} else if b.controlFailed {
		outcome = BatchFailed
	}
	b.mu.Unlock()
	// 正文结局已经固定，先撤销新业务资格，再输出终态；阻塞输出不能延长业务入口寿命。
	b.stopBatchWork()
	b.application.RequestStop()
	if outcome == BatchCompleted || outcome == BatchCanceled {
		applicationLogger.Info("batch workload completed", "operation", "batch_work_complete", "owner_id", b.application.id, "outcome", string(outcome))
	} else {
		applicationLogger.Error("batch workload ended", "operation", "batch_work_complete", "owner_id", b.application.id, "outcome", string(outcome))
	}
	observed = true
}

// finishBatchRun 业务作用：在Run的资源观察及最终日志结束后解除调用责任，实际资源关闭仍由原Application证明。
// 参数说明: 无。
// 返回：终态日志异常保留观察失败；runDone不能被当作ResourcesClosed。
func (b *Batch) finishBatchRun() {
	observed := false
	defer func() {
		_ = recover()
		b.mu.Lock()
		if !observed {
			b.observationFailed = true
		}
		b.runFinished = true
		close(b.runDone)
		b.mu.Unlock()
	}()
	applicationLogger.Info("batch run completed", "operation", "batch_complete", "owner_id", b.application.id, "resources_closed", b.application.Snapshot().Closed)
	observed = true
}

// batchResultError 业务作用：组合授权返回的首因和收尾事实，不因业务成功抹去资源未关闭状态。
// 参数说明：
// - report：本次独立观察。
// - waitErr：本次等待的附加错误，可能含取消或期限。
// 返回：有限错误集合；不展开错误正文或调用用户分类方法。
func batchResultError(report BatchReport, waitErr error) error {
	var observation, pending error
	if report.ObservationFailed {
		observation = ErrBatchObservation
	}
	if !report.ResourcesClosed {
		pending = ErrBatchPending
	}
	return errors.Join(report.PrimaryErr, report.LifecycleErr, waitErr, observation, pending)
}
