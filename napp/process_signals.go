package napp

import (
	"context"
	"errors"
	"os"
	"sync"
	"time"
)

var ErrBatchInterrupted = errors.New("napp: batch interrupted by process signal")

type processSignalTarget struct {
	application *Application
	service     *ServiceRunner
	batch       *Batch
	failure     sync.Once
}

// StartProcessSignals 业务作用：显式授予进程信号对本Service的停止和强退权限，保持默认Run不接管进程。
// 参数说明：
// - ctx：本信号订阅的寿命，取消仅解除订阅，不能代替运行器的实际关闭。
// 返回：独占SignalBroker；首信号正常停止，停止期间信号按130或143强退，宿主须保留owner至收尾结束再Shutdown。
func (r *ServiceRunner) StartProcessSignals(ctx context.Context) (*SignalBroker, error) {
	if r == nil || r.application == nil {
		observeSignalPlan(ErrSignalInput)
		return nil, ErrSignalInput
	}
	return startProcessSignals(ctx, &processSignalTarget{
		application: r.application,
		service:     r,
	})
}

// StartProcessSignals 业务作用：显式授予进程信号对有限正文的取消和进程退出权限，保留先完成正文的成功事实。
// 参数说明：
// - ctx：独立订阅寿命；应覆盖启动、正文及真实资源收尾，不使用已经结束的启动context。
// 返回：独占SignalBroker；正文终态前首信号中断并报告130或143，已成功正文收尾期间信号强退码为0。
func (b *Batch) StartProcessSignals(ctx context.Context) (*SignalBroker, error) {
	if b == nil || b.application == nil {
		observeSignalPlan(ErrSignalInput)
		return nil, ErrSignalInput
	}
	return startProcessSignals(ctx, &processSignalTarget{
		application: b.application,
		batch:       b,
	})
}

// ExitCode 业务作用：把固定终止信号映射为进程入口可以使用的退出码，不执行进程退出。
// 参数说明: 无。
// 返回：Interrupt为130、Terminate为143；None或未知值为0，不把非法枚举解释为真实信号。
func (signal ShutdownSignal) ExitCode() int {
	switch signal {
	case SignalInterrupt:
		return 130
	case SignalTerminate:
		return 143
	default:
		return 0
	}
}

// dispatch 业务作用：在唯一停止控制权下裁决首信号或强退，保护发布不经过日志或业务回调。
// 参数说明：
// - signal：读取任务已经识别的Interrupt或Terminate。
// 返回：非负值要求按该码强退，负值表示已请求协作停止或全部真实完成后忽略；本函数不执行I/O。
func (target *processSignalTarget) dispatch(signal ShutdownSignal) int {
	a := target.application
	a.stopControl.Lock()
	defer a.stopControl.Unlock()
	a.mu.Lock()
	stopping, closed := a.stopReason != StopNone, a.closed
	a.mu.Unlock()
	var cancel context.CancelFunc
	if b := target.batch; b != nil {
		b.mu.Lock()
		if closed && b.runFinished {
			b.mu.Unlock()
			return -1
		}
		terminal := b.outcome != BatchPending && b.outcome != BatchRunning
		if stopping || terminal {
			code := signal.ExitCode()
			// 先完成的正文成功不被后续清理信号覆盖；先被信号中断后迟到返回nil不能取得成功退出码。
			if b.outcome == BatchCompleted && b.interrupted == SignalNone && !b.controlFailed {
				code = 0
			}
			b.mu.Unlock()
			return code
		}
		// 与正文结局发布共用任务锁，先登记中断资格；取消只在全局Gate保护之后发出。
		b.interrupted = signal
		b.stopped = true
		if !b.claimed {
			b.claimed = true
			b.outcome, b.primary = BatchStopped, ErrBatchInterrupted
			b.workFinished, b.runFinished = true, true
			close(b.workDone)
			close(b.runDone)
		}
		cancel = b.cancel
		b.mu.Unlock()
	} else {
		target.service.mu.Lock()
		finished := target.service.runFinished
		target.service.mu.Unlock()
		if closed && finished {
			return -1
		}
		if stopping {
			return signal.ExitCode()
		}
	}
	var cause error
	if target.batch != nil {
		cause = ErrBatchInterrupted
	}
	// 与显式停止、启动失败和关键失败共用首次意图及原预算，信号不能覆盖已经登记的首因。
	a.beginStopLocked(StopSignal, cause, signal)
	if cancel != nil {
		cancel()
	}
	return -1
}

// fail 业务作用：信号控制异常时先关闭目标业务资格，不能在失去进程控制面的情况下继续提供服务。
// 参数说明: 无。
// 返回：最多记录一次固定失败并请求原资源收尾，不等待任意正文、日志或Close。
func (target *processSignalTarget) fail() {
	if target == nil {
		return
	}
	target.failure.Do(func() {
		a := target.application
		a.stopControl.Lock()
		a.mu.Lock()
		first := a.stopReason == StopNone
		a.mu.Unlock()
		if b := target.batch; b != nil && first {
			b.mu.Lock()
			// 控制失败先于正文结局时属于主失败；正文先成功后发生的观测失败只能追加收尾历史。
			b.controlFailed = b.outcome == BatchPending || b.outcome == BatchRunning
			b.mu.Unlock()
		}
		a.recordFailure(ErrSignalObserver)
		a.beginStopLocked(StopCriticalFailure, ErrSignalObserver, SignalNone)
		a.stopControl.Unlock()
		if target.batch != nil {
			target.batch.RequestStop()
		}
	})
}

// forceProcessExit 业务作用：在显式进程策略裁决强退后，让日志得到有界输出机会，随后终止整个进程。
// 参数说明：
// - code：固定信号退出码，或者先完成Batch正文的0。
// 返回：不返回；最多等待10毫秒日志确认，不执行业务defer，不声明资源或日志已经排干。
func (b *SignalBroker) forceProcessExit(code int) {
	b.mu.Lock()
	b.forceExit, b.forceExitCode = true, code
	b.mu.Unlock()
	select {
	case b.observed <- struct{}{}:
	default:
	}
	// 诊断输出不能成为强退门禁；独立观察任务堵塞或异常时仍在固定窗口后退出。
	timer := time.NewTimer(10 * time.Millisecond)
	select {
	case <-b.forceObserved:
	case <-timer.C:
	}
	timer.Stop()
	os.Exit(code)
}
