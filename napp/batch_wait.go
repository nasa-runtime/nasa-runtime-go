package napp

import "context"

// RequestStop 业务作用：让独立控制面无I/O地撤销Batch正文资格并请求协作取消，同时登记原资源收尾。
// 参数说明: 无。
// 返回：不等待启动、正文、defer、日志或资源；未Run时永久撤销运行资格，真实关闭仍须Wait或Shutdown观察。
func (b *Batch) RequestStop() {
	if b == nil || b.application == nil {
		return
	}
	b.mu.Lock()
	b.stopped = true
	if !b.claimed {
		b.claimed = true
		b.outcome, b.primary = BatchStopped, ErrClosed
		b.workFinished, b.runFinished = true, true
		close(b.workDone)
		close(b.runDone)
	}
	cancel := b.cancel
	b.mu.Unlock()
	// 先撤销全局业务资格再取消正文；实际正文及日志仍由workDone保护，不能因取消提前关闭依赖。
	b.application.RequestStop()
	if cancel != nil {
		cancel()
	}
}

// stopBatchWork 业务作用：撤销尚未进入的正文资格并请求正在执行的正文协作取消，不提前释放依赖。
// 参数说明: 无。
// 返回：无同步I/O，真实退出继续由workDone证明。
func (b *Batch) stopBatchWork() {
	b.mu.Lock()
	b.stopped = true
	cancel := b.cancel
	b.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// drainBatchWork 业务作用：只等待已准入正文的真实退出，准备失败时不等待永远不会开始的工作。
// 参数说明：
// - ctx：本次排干观察期限。
// 返回：未准入或真实退出后nil，正文业务失败不阻止已排干资源继续关闭。
func (b *Batch) drainBatchWork(ctx context.Context) error {
	b.mu.Lock()
	active := b.workStarted
	b.mu.Unlock()
	if !active {
		return nil
	}
	return waitConfigRequestCompletion(ctx, b.workDone, func() error {
		return nil
	})
}

// closeBatchResources 业务作用：登记原资源关闭责任，并确保首次撤销准入日志异常不丢失实际收尾。
// 参数说明：
// - ctx：本次观察预算，不取消后台排干过程。
// - retry：后续显式Wait可再次尝试未关闭资源，原Run只观察首次停止责任。
// 返回：本次关闭观察错误；异常转固定观察失败，Goexit仍执行关闭登记defer。
func (b *Batch) closeBatchResources(ctx context.Context, retry bool) (err error) {
	normal := false
	defer func() {
		_ = recover()
		if !normal {
			b.mu.Lock()
			b.observationFailed = true
			b.mu.Unlock()
			err = ErrBatchObservation
			// Gate已经保护时重复登记不再输出首次关闭日志，原owner继续持有依赖。
			b.application.beginStop()
		}
	}()
	if retry {
		err = b.application.Shutdown(ctx)
	} else {
		err = b.application.waitCurrentStop(ctx)
	}
	normal = true
	return err
}

// Wait 业务作用：等待原Run责任，再继续观察其尚未关闭的资源，不重新执行工作负载。
// 参数说明：
// - ctx：当前调用的总观察期限，取消不取消正文。
// 返回：独立报告及首因、收尾或等待错误；未Run且未请求停止返回ErrNotReady。
func (b *Batch) Wait(ctx context.Context) (BatchReport, error) {
	if b == nil || b.application == nil || ctx == nil {
		observeBatchCall(2, ErrBatchPlan)
		return BatchReport{}, ErrBatchPlan
	}
	b.mu.Lock()
	claimed := b.claimed
	b.mu.Unlock()
	if !claimed {
		observeBatchCall(2, ErrNotReady)
		return b.Snapshot(), ErrNotReady
	}
	err := waitConfigRequestCompletion(ctx, b.runDone, func() error {
		return nil
	})
	if err == nil {
		err = b.closeBatchResources(ctx, true)
	}
	report := b.Snapshot()
	result := batchResultError(report, err)
	if err == nil {
		err = result
	}
	observeBatchCall(2, err)
	return report, result
}

// Shutdown 业务作用：关闭共享准入、取消正文并等待原执行和资源责任，未运行时永久撤销Run资格。
// 参数说明：
// - ctx：本次总观察期限；超时后可继续Wait或Shutdown，不能据此提前关闭正在使用的依赖。
// 返回：独立报告及原业务、资源或等待错误；不强制终止goroutine，不重做正文。
func (b *Batch) Shutdown(ctx context.Context) (BatchReport, error) {
	if b == nil || b.application == nil || ctx == nil {
		observeBatchCall(3, ErrBatchPlan)
		return BatchReport{}, ErrBatchPlan
	}
	b.RequestStop()
	// 全局准入先关闭，之后才能观察实际正文退出；Drain会保留仍在使用的依赖。
	err := b.closeBatchResources(ctx, false)
	if waitErr := waitConfigRequestCompletion(ctx, b.runDone, func() error {
		return nil
	}); waitErr != nil {
		err = waitErr
	}
	report := b.Snapshot()
	result := batchResultError(report, err)
	if err == nil {
		err = result
	}
	observeBatchCall(3, err)
	return report, result
}
