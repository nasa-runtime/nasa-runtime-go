package nagrpc

import (
	"context"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// reserveHostCall 业务作用：在宿主原准入锁内取得同一请求的解码前预约。
// 参数说明：
// - ctx：已核对真实连接和方法身份的请求上下文。
// - connection：从传输取得的原 TCP 连接所有者，需在真正预约时复验。
// - path：实际登记的完整方法路径。
// - streaming：当前生成方法是否为流式调用。
// 返回：宿主与监听器均允许时交付原预约。宿主拒绝不会泄漏原错误或留下预留容量。
func (s *serverState) reserveHostCall(ctx context.Context, connection *acceptedConnection, path string, streaming bool) (context.Context, error) {
	if s.hostAdmission == nil {
		return s.reserveCall(ctx, connection, path, streaming)
	}
	unavailable := status.Error(codes.Unavailable, "application admission is not open")
	var mu sync.Mutex
	var reserved context.Context
	var reserveErr error
	called, open := false, true
	hostErr := s.hostAdmission(func() error {
		mu.Lock()
		defer mu.Unlock()
		// 原宿主受理已经返回时，迟到调用不能创建新的解码或业务责任。
		if !open {
			return unavailable
		}
		if !called {
			called = true
			reserved, reserveErr = s.reserveCall(ctx, connection, path, streaming)
		}
		return reserveErr
	})
	mu.Lock()
	open = false
	mu.Unlock()
	if reserveErr != nil {
		return ctx, reserveErr
	}
	if hostErr != nil || !called {
		// 宿主可能在取得本地预约后拒绝。此时上下文尚未交给 gRPC，必须先归还原预约。
		if reserved != nil {
			reservation, _ := reserved.Value(callReservationKey{}).(*callReservation)
			reservation.withdrawHostAdmission()
		}
		return ctx, unavailable
	}
	return reserved, nil
}

// withdrawHostAdmission 业务作用：宿主拒绝已执行的本地动作时撤回原预约及速率令牌。
// 参数说明: 无。
// 返回：未交给 gRPC 的独立预约退役。同一请求即使已被期限回调释放，也只归还这一次已消费令牌。
func (r *callReservation) withdrawHostAdmission() {
	s := r.owner
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.method != nil && r.method.rate.rate != 0 {
		rate := &r.method.rate
		rate.tokens = min(rate.burst, rate.tokens+1)
	}
	if r.stage == callReserved {
		r.stopTimers()
		r.releaseLocked()
	}
}
