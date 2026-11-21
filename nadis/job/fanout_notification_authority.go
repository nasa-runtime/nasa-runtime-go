package job

import (
	"context"
	"time"
)

type fanoutNotificationWorkKey struct{}

// prepareFanoutNotificationWrite 业务作用：复验通知及可选共同域关闭和本次写入准入，不把未通过Raw门禁的同形意图记为已发送。
// 参数说明：
// - ctx：仅内部接收或容量RPC携带的控制上下文，不传入业务Handler。
// - stage：内部固定accept或capacity阶段。
// - intent：当前Raw实际冻结的原意图，不能使用另一调用的待核对键。
// 返回：无通知控制时为nil、true；本处理域已关闭、原节点窗口耗尽或阶段意图不匹配时false，成功也须在Raw实际授权后另行登记。
func prepareFanoutNotificationWrite(ctx context.Context, stage, intent string) (*fanoutNotificationCall, bool) {
	call, _ := ctx.Value(fanoutNotificationWorkKey{}).(*fanoutNotificationCall)
	if call == nil {
		return nil, true
	}
	s := call.consumer
	s.mu.Lock()
	defer s.mu.Unlock()
	// 捕获的接收窗口不能被后来心跳复活，停止之前尚未授权的通知也不能再调整持久可见性。
	commonClosed := s.executor.runtime != nil && s.executor.runtime.admission.closed()
	if s.stopped || commonClosed || !time.Now().Before(call.nodeDeadline) || call.description.Stage != stage || call.description.RequestIntentDigest != intent {
		return nil, false
	}
	return call, stage == "accept" || stage == "capacity"
}

// recordFanoutNotificationSend 业务作用：仅在Raw共同门禁已授权后登记该通知的真实发送责任，关闭后的迟到事实仍保持原归属。
// 参数说明：
// - call：先前已取得通知准入的原调用，普通Raw调用为空。
// - stage：该Raw已授权的固定阶段。
// 返回：无；不重新开放准入，不持Raw共同锁取得通知锁，也不调用上下文或任意外部方法。
func recordFanoutNotificationSend(call *fanoutNotificationCall, stage string) {
	if call == nil {
		return
	}
	s := call.consumer
	s.mu.Lock()
	defer s.mu.Unlock()
	switch stage {
	case "accept":
		call.acceptSent = true
	case "capacity":
		call.capacitySent = true
	}
}

// notificationNodeDeadline 业务作用：以同Registry精确Worker的当前完整确认限定本次通知的初始处理窗口。
// 参数说明：
// - worker：原冻结绑定的精确有序索引。
// 返回：当前存活ACTIVE截止；登记在途、未决、撤能力、非ACTIVE或过期时拒绝，不登记、续心跳或输出锁内日志。
func (s *fanoutNotificationConsumerState) notificationNodeDeadline(worker int) (time.Time, error) {
	declaration := s.catalog.ordered[worker].declaration
	registry := s.catalog.registry
	registry.mu.Lock()
	now := time.Now()
	_, registered := registry.confirmedWorkers[declaration]
	_, fanout := registry.confirmedFanout[declaration]
	_, retired := registry.retiredCapabilities[declaration]
	valid := registry.checkLivenessLocked(now) == nil && !registry.authorityStarted.IsZero() &&
		!registry.active && !registry.registrationUncertain && registry.pendingHeartbeat == nil &&
		registry.confirmedState == "ACTIVE" && registered && fanout && !retired && registry.fanoutHeartbeatAdmissionLocked()
	remaining := registry.remainingLocked(now)
	registry.mu.Unlock()
	// 远端相同目标不代表本地处理域已经确认可接收，证据不足不能承诺新工作。
	if !valid || remaining <= 0 {
		return time.Time{}, ErrFanoutHandlerAuthority
	}
	return now.Add(remaining), nil
}

// rpcContext 业务作用：按原通知窗口、原调用和单次30秒限制内部RPC并保留可选共同域保护，不以后来节点刷新重新计时。
// 参数说明：
// - ctx：原业务协作取消及可选总预算。
// - write：接收及容量写入时为真，才携带本通知发送授权控制。
// 返回：独立取消的RPC上下文，业务上下文不携带该私有写入控制；旧窗口或调用取消最终由对应阶段复验。
func (p *fanoutNotificationCall) rpcContext(ctx context.Context, write bool) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(30 * time.Second)
	if p.nodeDeadline.Before(deadline) {
		deadline = p.nodeDeadline
	}
	if p.consumer.executor.runtime != nil {
		ctx = context.WithValue(ctx, runtimeHandlerAdmissionKey{}, p.consumer.executor.runtime.admission)
	}
	bounded, cancel := context.WithDeadline(ctx, deadline)
	if write {
		bounded = context.WithValue(bounded, fanoutNotificationWorkKey{}, p)
	}
	return bounded, cancel
}

// authorityError 业务作用：在新的持久或业务交接前复验原通知窗口及当前私有登记，停止不能被误作容量不足。
// 参数说明: 无。
// 返回：当前阶段仍可继续为nil；原窗口、登记或本地准入失效时固定拒绝，不改变已确认事实或伪造未知。
func (p *fanoutNotificationCall) authorityError() error {
	s := p.consumer
	if !time.Now().Before(p.nodeDeadline) {
		return ErrFanoutHandlerAuthority
	}
	if _, err := s.notificationNodeDeadline(p.worker); err != nil {
		return err
	}
	s.mu.Lock()
	stopped := s.stopped
	s.mu.Unlock()
	s.executor.mu.Lock()
	stopped = stopped || s.executor.stopped
	s.executor.mu.Unlock()
	if stopped || s.executor.catalogClosed() || s.catalog.registry.admission.closed() {
		return ErrFanoutNotificationAdmission
	}
	return nil
}
