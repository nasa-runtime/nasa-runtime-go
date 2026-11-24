package napp

import "nasa/nagrpc"

// RegisterGRPCService 业务作用：在当前 Service 启动窗口冻结一个生成 gRPC 服务，由应用统一装配。
// 参数说明：
// - service：标准生成的服务描述及对应实现，调用期间保持稳定。
// 返回：登记成功后归属于本次监听计划；未配置分阶段 gRPC、启动失权、关闭、重名和无效描述均拒绝。
func (h *ServiceHook) RegisterGRPCService(service nagrpc.Service) (err error) {
	admitted := false
	defer func() {
		if admitted {
			defer h.release()
		}
		observeServiceHook(err)
	}()
	if err := h.acquire(); err != nil {
		return err
	}
	admitted = true
	err = h.registerGRPCService(service)
	if err == nil {
		applicationLogger.Info("service gRPC registered", "operation", "service_grpc_registered", "owner_id", h.application.id)
	}
	return err
}

// registerGRPCService 业务作用：在应用资格与窗口状态的共同门禁下提交一项服务，阻止迟到调用扩展计划。
// 参数说明：
// - service：等待校验并复制的生成路由和实现。
// 返回：提交成功时登记一项；拒绝保持原目录，不绑定端口或执行日志。
func (h *ServiceHook) registerGRPCService(service nagrpc.Service) error {
	h.application.gate.mu.RLock()
	defer h.application.gate.mu.RUnlock()
	h.mu.Lock()
	defer h.mu.Unlock()
	// 应用停止和窗口封口都收回登记资格，持有早期取得的句柄不能绕过复验。
	if !h.open || h.application.gate.closed {
		return ErrServiceHookClosed
	}
	if err := h.ctx.Err(); err != nil {
		return err
	}
	if h.grpc == nil || h.grpc.registry == nil {
		return ErrServicePlan
	}
	return h.grpc.registry.Register(service)
}
