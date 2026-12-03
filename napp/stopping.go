package napp

import (
	"context"
	"errors"
	"time"
)

// StopReason 表达首次在应用锁下登记的停止意图，不表示资源已经退出。
type StopReason string

const (
	StopNone            StopReason = ""
	StopRequested       StopReason = "requested"
	StopSignal          StopReason = "signal"
	StopStartupFailure  StopReason = "startup_failed"
	StopCriticalFailure StopReason = "critical_failed"
)

var ErrStopObservation = errors.New("napp: stop control observation failed")

// protect 业务作用：仅在内存中不可逆撤销业务准入，使控制面不受同步日志阻塞影响。
// 参数说明: 无。
// 返回：是否首次关闭及诊断序号；不输出日志或等待实际资源。
func (g *Gate) protect() (bool, uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	changed := !g.closed
	g.closed = true
	g.open = false
	g.transport = false
	if changed {
		g.revision++
	}
	return changed, g.revision
}

// observeStop 业务作用：观察已经发布的准入撤销事实，不持有控制锁执行日志I/O。
// 参数说明：
// - revision：首次撤销时保存的本实例诊断序号。
// 返回：同步输出结束后返回；调用者必须保留输出异常和实际完成责任。
func (g *Gate) observeStop(revision uint64) {
	if g.logger != nil {
		g.logger.Info("application admission closed", "operation", "admission_stop", "state_sequence", revision)
	}
}

// RequestStop 业务作用：无I/O地请求显式停止，立即撤销业务资格并登记唯一后台收尾责任。
// 参数说明: 无。
// 返回：不等待启动回调、日志、排干或关闭；Shutdown继续观察或重试原资源责任。
func (a *Application) RequestStop() {
	if a == nil || a.gate == nil {
		return
	}
	a.beginStopReason(StopRequested, nil)
}

// Stopping 业务作用：让应用运行控制面等待首个停止意图，不轮询就绪状态或错误历史。
// 参数说明: 无。
// 返回：首次停止时关闭的固定通知；通知之前业务资格已撤销，通知不证明日志或资源退出，零值返回nil。
func (a *Application) Stopping() <-chan struct{} {
	if a == nil {
		return nil
	}
	return a.stopRequested
}

// beginStopReason 业务作用：冻结首个停止原因并登记共享关闭尝试，之后的失败只能补充历史而不能改写首因。
// 参数说明：
// - reason：显式停止、启动失败或关键任务失败的封闭内部分类。
// - cause：对应首次业务错误，显式停止为nil，不调用其格式化或分类方法。
// 返回：本次后台尝试的通知；任意数量调用者共享一个活动尝试，失败后可再次尝试未释放资源。
func (a *Application) beginStopReason(reason StopReason, cause error) <-chan struct{} {
	// 同一控制锁串行交接首次保护的日志责任，避免另一请求抢先登记而丢失该次输出。
	a.stopControl.Lock()
	defer a.stopControl.Unlock()
	return a.beginStopLocked(reason, cause, SignalNone)
}

// beginStartupDeadline 业务作用：为到期的启动栈和服务控制任务统一裁决此时缺少的 gRPC 注册证据。
// 参数说明：
// - cause：已由原启动期限触发的错误，包含调用栈已发现的失败。
// 返回：原停机通知。首次期限失败保留 gRPC 注册分类和 deadline，停止已登记时维持原首因。
func (a *Application) beginStartupDeadline(cause error) <-chan struct{} {
	a.stopControl.Lock()
	defer a.stopControl.Unlock()
	a.mu.Lock()
	stopped := a.stopReason != StopNone
	registry := a.initializerReadiness
	a.mu.Unlock()
	reason := StopStartupFailure
	if !stopped {
		// 只给已授权传输且仍缺少 gRPC 注册证据的启动归因。初始化或其它注册超时不能借用该分类。
		if a.grpcRegistrationStartup && a.grpcRegistrationAwaitingConfirmation(registry) {
			reason = StopCriticalFailure
			cause = errors.Join(ErrCriticalTaskExit, ErrGRPCRegistration, context.DeadlineExceeded, cause)
		}
		a.recordFailure(cause)
	}
	return a.beginStopLocked(reason, cause, SignalNone)
}

// beginStopLocked 业务作用：在停止控制权已经串行化时原子保存首因和信号，建立唯一原预算及后台关闭责任。
// 参数说明：
// - reason：已由调用方裁决的首次候选原因。
// - cause：候选原因的原始错误，正常请求或Service信号为nil。
// - signal：信号停止的固定分类，其它原因使用SignalNone。
// 返回：原关闭尝试；调用方必须持有stopControl，不能在持有资源或业务任务锁时进入。
func (a *Application) beginStopLocked(reason StopReason, cause error, signal ShutdownSignal) <-chan struct{} {
	// 先保护再发布停止通知；收到通知的宿主不能继续利用旧的业务资格。
	changed, revision := a.gate.protect()
	a.mu.Lock()
	if a.stopReason == StopNone {
		a.stopReason, a.stopErr, a.stopSignal = reason, cause, signal
		a.shutdownCtx = context.Background()
		if a.shutdownTimeout > 0 {
			// 首次停止固定整条排干链的单调期限，之后阶段切换及重新观察都不能重新授予完整预算。
			a.shutdownDeadline = time.Now().Add(a.shutdownTimeout)
			a.shutdownCtx, a.shutdownCancel = context.WithDeadline(context.Background(), a.shutdownDeadline)
		}
		close(a.stopRequested)
	}
	a.stopping = true
	if !a.started {
		a.started = true
		close(a.startupDone)
	}
	cancel := a.startCancel
	if a.closed {
		completed := make(chan struct{})
		close(completed)
		a.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		return completed
	}
	if a.stopAttempt == nil {
		a.stopAttempt = make(chan struct{})
		go a.runStopRequest(a.stopAttempt, changed, revision)
	}
	attempt := a.stopAttempt
	a.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return attempt
}

// runStopRequest 业务作用：让首次保护日志与真实逆序清理共用后台责任，控制日志异常不能遗失资源收尾。
// 参数说明：
// - attempt：本次关闭尝试的唯一通知，只有原清理过程可以完成它。
// - changed：本次是否负责首次准入撤销输出。
// - revision：撤销时的诊断序号，不作为外部租约。
// 返回：日志和原清理实际结束后才完成尝试；日志异常记录固定次要失败，不覆盖首次停止原因。
func (a *Application) runStopRequest(attempt chan struct{}, changed bool, revision uint64) {
	observed := false
	// 独立清理defer保证日志panic或Goexit仍进入原排干过程，不能只关闭通知而遗留资源。
	defer a.stopPlan(attempt)
	defer func() {
		_ = recover()
		defer func() {
			_ = recover()
		}()
		if !observed {
			a.recordFailure(ErrStopObservation)
			a.logger.Error("application stop observation failed", "operation", "stop_observation_failed", "reason", "observation_failed")
		}
	}()
	if changed {
		a.gate.observeStop(revision)
	}
	observed = true
}
