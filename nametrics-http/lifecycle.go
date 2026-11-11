package nametrics_http

import (
	"context"
	"errors"
	"sync"
)

var (
	ErrNotStopped           = errors.New("nametrics-http: handler admission is still open")
	ErrLifecycleObservation = errors.New("nametrics-http: lifecycle observation did not complete normally")
)

type handlerLifetime struct {
	mu                sync.Mutex
	stopping          bool
	pending           int
	idle              chan struct{}
	done              chan struct{}
	drained           bool
	err               error
	observerTimeouts  uint64
	timeoutsSaturated bool
}

// StopAdmission 业务作用：不可逆撤销本处理器的新采集资格，并接管已有请求及停止观察的排干责任。
// 参数说明: 无。
// 返回：仅执行短内存门禁，不等待来源、响应或日志；原请求继续遵守自己的预算，不关闭读者或监听器。
func (h *Handler) StopAdmission() {
	if h == nil || h.state == nil {
		return
	}
	h.state.stopAdmission()
}

// Wait 业务作用：观察停止门禁前已进入的全部请求及停止日志是否真实退出。
// 参数说明：
// - ctx：只限制本次观察窗口，不取消已有请求、转移责任或延长其原预算。
// 返回：真实排干且观察正常时nil；未停止ErrNotStopped，异常日志ErrLifecycleObservation，等待超时返回原context错误。
func (h *Handler) Wait(ctx context.Context) error {
	if h == nil || h.state == nil || ctx == nil {
		return ErrInvalid
	}
	return h.state.wait(ctx)
}

// Drain 业务作用：以同一原处理器状态停止新采集并观察真实请求与日志排干，供宿主生命周期接线。
// 参数说明：
// - ctx：本次观察预算，不强制终止响应写入或关闭借用来源。
// 返回：沿Wait裁决；超时可再次观察，后续停止拒绝响应仍由宿主连接和路由生命周期负责。
func (h *Handler) Drain(ctx context.Context) error {
	if h == nil || h.state == nil || ctx == nil {
		return ErrInvalid
	}
	state := h.state
	state.stopAdmission()
	return state.wait(ctx)
}

// enterRequest 业务作用：把停止前进入的全部HTTP处理责任计入排干，而不把认证拒绝当成采集额度。
// 参数说明: 无。
// 返回：成功计费时第一个值为true；停止后或计数空间耗尽拒绝，不访问读者和网络。
func (s *handlerState) enterRequest() (bool, bool) {
	s.lifetime.mu.Lock()
	defer s.lifetime.mu.Unlock()
	if s.lifetime.stopping {
		return false, true
	}
	if s.lifetime.pending == int(^uint(0)>>1) {
		return false, false
	}
	s.lifetime.pending++
	return true, false
}

// leaveRequest 业务作用：实际正文、写入defer及终态日志全部退出后归还生命周期责任。
// 参数说明: 无。
// 返回：最后一份停止前责任归还时发布idle，不能由context取消代替真实退出。
func (s *handlerState) leaveRequest() {
	s.lifetime.mu.Lock()
	defer s.lifetime.mu.Unlock()
	s.lifetime.pending--
	if s.lifetime.stopping && s.lifetime.pending == 0 {
		close(s.lifetime.idle)
	}
}

// stopAdmission 业务作用：以同一门禁裁决新请求与唯一停止责任，防止排干期间重新形成来源借用。
// 参数说明: 无。
// 返回：先保护后启动唯一观察任务；重复调用不创建任务、不延长原请求责任。
func (s *handlerState) stopAdmission() {
	s.lifetime.mu.Lock()
	if s.lifetime.stopping {
		s.lifetime.mu.Unlock()
		return
	}
	// 撤销新资格先于任何日志I/O，观察器超时或日志阻塞不能再次开放本实例。
	s.lifetime.stopping = true
	pending := s.lifetime.pending
	if pending == 0 {
		close(s.lifetime.idle)
	}
	s.lifetime.mu.Unlock()
	go s.finishStop(pending)
}

// wait 业务作用：保持独立观察预算，并让实际完成优先于已过期的观察context。
// 参数说明：
// - ctx：调用方观察窗口，已由公开入口确认非nil。
// 返回：原排干错误或观察错误；未停止不等待，失败不会归还尚在执行的请求责任。
func (s *handlerState) wait(ctx context.Context) error {
	s.lifetime.mu.Lock()
	if !s.lifetime.stopping {
		s.lifetime.mu.Unlock()
		return ErrNotStopped
	}
	s.lifetime.mu.Unlock()
	select {
	case <-s.lifetime.done:
		return s.lifetime.err
	default:
	}
	select {
	case <-s.lifetime.done:
		return s.lifetime.err
	case <-ctx.Done():
		err := ctx.Err()
		if err == nil {
			err = ErrInvalid
		}
		s.lifetime.mu.Lock()
		defer s.lifetime.mu.Unlock()
		if s.lifetime.drained {
			return s.lifetime.err
		}
		if err == context.DeadlineExceeded {
			if s.lifetime.observerTimeouts == ^uint64(0) {
				s.lifetime.timeoutsSaturated = true
			} else {
				s.lifetime.observerTimeouts++
			}
		}
		return err
	}
}

// finishStop 业务作用：独占等待真实请求排干与停止日志，保证日志异常不会提前释放来源依赖。
// 参数说明：
// - pending：门禁关闭时的独立在途规模，仅用于固定生命周期诊断。
// 返回：无返回值；完成通知只在全部实际请求和生命周期日志退出后发布，不输出原异常内容。
func (s *handlerState) finishStop(pending int) {
	failed := !observeLifecycle(func() {
		httpLogger.Info("Metrics handler admission closed", "operation", "handler_stopping", "owner_id", s.id, "pending_requests", pending)
	})
	// idle只由停止前最后一份实际责任发布；观察超时不能越过这道关闭门禁。
	<-s.lifetime.idle
	if !observeLifecycle(func() {
		httpLogger.Info("Metrics handler requests completed", "operation", "handler_drained", "owner_id", s.id)
	}) {
		failed = true
	}
	warned := false
	for {
		s.lifetime.mu.Lock()
		if !warned && s.lifetime.observerTimeouts > 0 {
			timeouts := s.lifetime.observerTimeouts
			s.lifetime.mu.Unlock()
			// 等待只观察责任，超时事实在排干阶段汇总一次，不能令调用者受日志I/O阻塞。
			if !observeLifecycle(func() {
				httpLogger.Warn("Metrics handler drain observation exceeded budget", "operation", "handler_wait_timeout", "owner_id", s.id, "observer_timeouts", timeouts)
			}) {
				failed = true
			}
			warned = true
			continue
		}
		if failed {
			s.lifetime.err = ErrLifecycleObservation
		}
		// 真实完成与最终观察状态一起发布，随后Wait不会因旧context已取消而否认实际排干。
		s.lifetime.drained = true
		close(s.lifetime.done)
		s.lifetime.mu.Unlock()
		return
	}
}

// observeLifecycle 业务作用：隔离停止诊断的panic和Goexit，并等待其正文与defer真实结束。
// 参数说明：
// - action：固定生命周期日志，不得访问读者或携带外部错误内容。
// 返回：正常返回时true；异常false，不重复日志、不把退出误当成请求已排干。
func observeLifecycle(action func()) bool {
	done := make(chan struct{})
	normal := false
	go func() {
		defer close(done)
		defer func() {
			_ = recover()
		}()
		action()
		normal = true
	}()
	<-done
	return normal
}
