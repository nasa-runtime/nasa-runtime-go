package napp

import (
	"context"

	notify "nasa/nanotify-core"
)

// RegisterNotificationProvider 业务作用：在本代UserHook窗口登记原声明允许的业务渠道，不创建客户端或转移其关闭权。
// 参数说明：
// - providerID：同代通知计划声明且启用的custom渠道，default由业务显式初始化进程入口。
// - provider：业务拥有的并发安全实现，登记时不调用。
// 返回：原运行时登记结果，窗口退出、应用停止或未配置通知拒绝，真实日志退出前保留窗口责任。
func (h *ServiceHook) RegisterNotificationProvider(providerID string, provider notify.Notifier) error {
	owner, ctx, err := h.acquireNotificationWindow()
	if err != nil {
		return err
	}
	defer h.release()
	return owner.RegisterCustom(ctx, providerID, provider)
}

// NotificationRoute 业务作用：让UserHook中的有限启动操作取得原队列路由，通知只入队并等待全应用就绪。
// 参数说明：
// - providerID：本代计划显式引用的精确渠道。
// 返回：原路由及存在事实，未配置、窗口关闭或停止拒绝，不调用通知实现。
func (h *ServiceHook) NotificationRoute(providerID string) (notify.AlertRoute, bool, error) {
	owner, _, err := h.acquireNotificationWindow()
	if err != nil {
		return notify.AlertRoute{}, false, err
	}
	defer h.release()
	return owner.Route(providerID)
}

// acquireNotificationWindow 业务作用：把通知登记或路由装配纳入原窗口实际责任，并复验本代应用资格。
// 参数说明: 无。
// 返回：固定原运行时与启动context；失败不保留窗口名额，拒绝后锁外输出固定诊断。
func (h *ServiceHook) acquireNotificationWindow() (runtime *NotificationRuntime, ctx context.Context, err error) {
	admitted, returned := false, false
	defer func() {
		if err != nil || !returned {
			if admitted {
				defer h.release()
			}
			observed := err
			if observed == nil {
				observed = ErrNotificationRuntimeInterrupted
			}
			observeNotificationRuntime(nil, ctx, "service_notification_registration", observed)
		}
	}()
	if err = h.acquire(); err != nil {
		return nil, nil, err
	}
	admitted = true
	h.mu.Lock()
	ctx, owner := h.ctx, h.notifications
	h.mu.Unlock()
	h.application.gate.mu.RLock()
	closed := h.application.gate.closed
	h.application.gate.mu.RUnlock()
	if closed {
		// 原全局资格已撤销，旧UserHook引用不能继续扩展渠道图。
		return nil, ctx, ErrServiceHookClosed
	}
	if err = ctx.Err(); err != nil {
		return nil, ctx, err
	}
	if owner == nil || owner.runtime.Load() == nil {
		return nil, ctx, ErrNotificationRuntimeInvalid
	}
	returned = true
	return owner.runtime.Load(), ctx, nil
}
