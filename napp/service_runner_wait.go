package napp

import (
	"context"
	"errors"
)

// RequestStop 业务作用：让宿主或独立信号控制面无I/O请求本实例停止，不等待正在使用资源的任务。
// 参数说明: 无。
// 返回：原应用立即撤销资格并登记收尾，Run或Shutdown继续证明真实完成。
func (r *ServiceRunner) RequestStop() {
	if r == nil || r.application == nil {
		return
	}
	r.application.RequestStop()
}

// closeServiceResources 业务作用：观察原应用的排干与关闭，不因观察日志异常遗失已登记的资源责任。
// 参数说明：
// - ctx：当前观察预算，不截断后台资源操作。
// - retry：仅显式后续观察可以重试已失败尝试，原Run只观察首次停止责任。
// 返回：原关闭结果；观察异常保留固定错误，Goexit仍执行异常责任记录。
func (r *ServiceRunner) closeServiceResources(ctx context.Context, retry bool) (err error) {
	normal := false
	defer func() {
		_ = recover()
		if !normal {
			r.mu.Lock()
			r.observationFailed = true
			r.mu.Unlock()
			err = ErrServiceObservation
		}
	}()
	if retry {
		err = r.application.Shutdown(ctx)
	} else {
		r.application.mu.Lock()
		attempt := r.application.stopAttempt
		r.application.mu.Unlock()
		if attempt == nil {
			err = r.application.Snapshot().Err
		} else {
			err = r.application.waitStopAttempt(ctx, attempt)
		}
	}
	normal = true
	return err
}

// Wait 业务作用：等待原Run及控制任务真实结束，再继续观察尚未释放的资源，不重新启动任何任务。
// 参数说明：
// - ctx：本次总观察预算，取消不请求服务停止。
// 返回：独立报告与原始首因、次要收尾和等待错误；Run及Shutdown均未受理时返回ErrNotReady。
func (r *ServiceRunner) Wait(ctx context.Context) (ServiceReport, error) {
	return r.waitService(ctx, 2)
}

// waitService 业务作用：让等待和停止入口共享原运行凭据及有界观察日志。
// 参数说明：
// - ctx：本次观察期限，不创建额外等待任务。
// - operation：Wait或Shutdown的固定内部入口序号。
// 返回：本次快照和真实责任错误，超时不提前宣布资源关闭。
func (r *ServiceRunner) waitService(ctx context.Context, operation int) (ServiceReport, error) {
	if r == nil || r.application == nil || ctx == nil {
		observeServiceCall(operation, ErrServicePlan)
		return ServiceReport{ExitCode: -1}, ErrServicePlan
	}
	r.mu.Lock()
	claimed := r.claimed
	r.mu.Unlock()
	if !claimed {
		observeServiceCall(operation, ErrNotReady)
		return r.Snapshot(), ErrNotReady
	}
	err := waitConfigRequestCompletion(ctx, r.runDone, func() error {
		return nil
	})
	if err == nil {
		err = r.closeServiceResources(ctx, true)
	}
	report := r.Snapshot()
	result := serviceResultError(report, err)
	if err == nil {
		err = result
	}
	observeServiceCall(operation, err)
	return report, result
}

// Shutdown 业务作用：请求停止并等待原Run责任；未运行时永久占用运行资格并完成空启动的收尾观察。
// 参数说明：
// - ctx：本次总观察预算，超时后仍可继续Wait或Shutdown。
// 返回：独立报告及业务、收尾或等待错误，不强制终止goroutine或进程。
func (r *ServiceRunner) Shutdown(ctx context.Context) (report ServiceReport, err error) {
	if r == nil || r.application == nil || ctx == nil {
		observeServiceCall(3, ErrServicePlan)
		return ServiceReport{ExitCode: -1}, ErrServicePlan
	}
	r.mu.Lock()
	beforeRun := !r.claimed
	if beforeRun {
		r.claimed = true
	}
	r.mu.Unlock()
	if !beforeRun {
		r.RequestStop()
		return r.waitService(ctx, 3)
	}
	close(r.controlDone)
	defer func() {
		report = r.Snapshot()
		err = serviceResultError(report, err)
	}()
	defer r.finishServiceRun()
	observed := false
	defer func() {
		_ = recover()
		if !observed {
			r.mu.Lock()
			r.observationFailed = true
			r.mu.Unlock()
			err = ErrServiceObservation
		}
	}()
	r.RequestStop()
	err = r.closeServiceResources(ctx, false)
	observeServiceCall(3, err)
	observed = true
	return
}

// serviceResultError 业务作用：合并首次停止与次要收尾事实，正常退出码不能抹去仍未完成的资源责任。
// 参数说明：
// - report：当前独立观察，原错误只向授权调用者返回。
// - waitErr：当前观察的附加错误。
// 返回：有限错误集合，不格式化错误正文或调用用户分类方法。
func serviceResultError(report ServiceReport, waitErr error) error {
	var observation, pending error
	if report.ObservationFailed {
		observation = ErrServiceObservation
	}
	if !report.ResourcesClosed {
		pending = ErrServicePending
	}
	return errors.Join(report.PrimaryErr, report.LifecycleErr, waitErr, observation, pending)
}
