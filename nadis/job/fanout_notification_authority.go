package job

import (
	"context"
	"time"
)

type fanoutNotificationWorkKey struct{}
type fanoutSignalWindowKey struct{}

type fanoutSignalWindow struct {
	parent   context.Context
	deadline time.Time
}

// prepareFanoutNotificationWrite 业务作用：复验通知及可选共同域关闭和本次写入准入，不把未通过Raw门禁的同形意图记为已发送。
// 参数说明：
// - ctx：接收或容量操作的原上下文，保留通知截止归属，当前持久命令可能另外收紧写入期限。
// - stage：内部固定accept或capacity阶段。
// - intent：当前Raw实际冻结的原意图，不能使用另一调用的待核对键。
// 返回：普通 Raw 调用返回空通知及 nil。停止或意图不匹配返回 ErrFanoutNotificationAdmission；受管提示按实际期限分类。成功后仍须经过 Raw 共同门禁。
func prepareFanoutNotificationWrite(ctx context.Context, stage, intent string) (*fanoutNotificationCall, error) {
	call, _ := ctx.Value(fanoutNotificationWorkKey{}).(*fanoutNotificationCall)
	if call == nil {
		return nil, nil
	}
	s := call.consumer
	s.mu.Lock()
	// 真实关闭与阶段不匹配始终拒绝新写入，不能因同一提示也已到期而隐藏关闭。
	commonClosed := s.executor.runtime != nil && s.executor.runtime.admission.closed()
	closed := s.stopped || commonClosed || call.description.Stage != stage ||
		call.description.RequestIntentDigest != intent || (stage != "accept" && stage != "capacity")
	expired := !time.Now().Before(call.nodeDeadline)
	s.mu.Unlock()
	if closed || (expired && !call.fromSignalLoop) {
		return nil, ErrFanoutNotificationAdmission
	}
	// 等锁期间仍消耗原通知窗口。只结束可证实由旧提示截止的受管调用，并在取得实际发送权前拒绝。
	if err := layoutCallContext(ctx); err != nil {
		return nil, fanoutSignalPreflightError(ctx, err)
	}
	return call, nil
}

// recordFanoutNotificationSend 业务作用：在最后一次本地等待后复验实际写入窗口，再登记原通知的发送责任。
// 参数说明：
// - rpc：实际发出持久命令的有界上下文，通知内部使用标准派生上下文。
// - call：先前已取得通知准入的原调用，普通Raw调用为空。
// - stage：该Raw已授权的固定阶段。
// 返回：成功后可立即进入客户端。通知关闭或期限耗尽时拒绝，且尚未登记发送。持锁期间不做网络 I/O 或调用宿主。
func recordFanoutNotificationSend(rpc context.Context, call *fanoutNotificationCall, stage string) error {
	if call == nil {
		return layoutCallContext(rpc)
	}
	s := call.consumer
	s.mu.Lock()
	defer s.mu.Unlock()
	// 发送登记也可能等待消费者的锁，必须在最后一次等待后确认窗口，避免把本地到期记成写入未决。
	commonClosed := s.executor.runtime != nil && s.executor.runtime.admission.closed()
	if s.stopped || commonClosed || s.catalog.registry.admission.closed() {
		return ErrFanoutNotificationAdmission
	}
	if err := layoutCallContext(rpc); err != nil {
		return err
	}
	switch stage {
	case "accept":
		call.acceptSent = true
	case "capacity":
		call.capacitySent = true
	}
	return nil
}

// clearUnsentFanoutNotification 业务作用：明确本次命令尚未编码 EVAL 时撤下对应阶段的发送登记，避免关联其它调用的未决。
// 参数说明：
// - call：原消息的通知控制，显式 Raw 调用为空。
// - stage：本次确定未发出命令的接收或容量阶段。
// 返回：无；只撤下本通知的对应阶段标记，之前确认的接收事实和独立待核对账继续有效。
func clearUnsentFanoutNotification(call *fanoutNotificationCall, stage string) {
	if call == nil {
		return
	}
	s := call.consumer
	s.mu.Lock()
	defer s.mu.Unlock()
	switch stage {
	case "accept":
		call.acceptSent = false
	case "capacity":
		call.capacitySent = false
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
	if p.consumer.executor.runtime != nil {
		ctx = context.WithValue(ctx, runtimeHandlerAdmissionKey{}, p.consumer.executor.runtime.admission)
	}
	bounded, cancel := context.WithDeadline(ctx, minSignalDeadline(p.nodeDeadline))
	if write {
		bounded = context.WithValue(bounded, fanoutNotificationWorkKey{}, p)
		if p.fromSignalLoop {
			bounded = context.WithValue(bounded, fanoutSignalWindowKey{}, fanoutSignalWindow{
				parent:   ctx,
				deadline: p.nodeDeadline,
			})
		}
	}
	return bounded, cancel
}

// fanoutSignalReadError 业务作用：在原提示的只读阶段区分提示失权、调用预算耗尽和真实读取故障。
// 参数说明：
// - parent：信号循环原工作上下文，父级终止优先交给监督。
// - rpc：该只读阶段实际使用的有界上下文。
// - deadline：通知开始后只允许收紧的原节点截止。
// - err：该阶段的确定结果或固定读取错误。
// 返回：由原提示截止引起的到期为资格拒绝。父级取消、独立布局期限及来源或协议错误沿各自结局返回。
func fanoutSignalReadError(parent, rpc context.Context, deadline time.Time, err error) error {
	if err != nil && err != ErrLayoutContext {
		return err
	}
	if parent.Err() != nil {
		return ErrLayoutContext
	}
	if err == nil {
		err = layoutCallContext(rpc)
	}
	if err == ErrLayoutContext && rpc.Err() != context.Canceled && !time.Now().Before(deadline) {
		rpcDeadline, _ := rpc.Deadline()
		parentDeadline, bounded := parent.Deadline()
		// 仅本次只读命令由提示截止先终止时才能舍弃提示，不能掩盖工作上下文或独立调用期限耗尽。
		if rpcDeadline.Equal(deadline) && (!bounded || deadline.Before(parentDeadline)) {
			return ErrFanoutHandlerAuthority
		}
	}
	return err
}

// fanoutSignalPreflightError 业务作用：在持久命令发送前按实际读或写门禁的上下文裁决旧提示期限。
// 参数说明：
// - rpc：当前真实步骤使用的上下文，可受更短的独立期限约束。
// - err：尚未发送持久变更时的实际错误。
// 返回：可证实仅由信号循环的原提示窗口导致的到期为资格拒绝，其余错误原样返回。
func fanoutSignalPreflightError(rpc context.Context, err error) error {
	if err != ErrLayoutContext || rpc == nil {
		return err
	}
	window, ok := rpc.Value(fanoutSignalWindowKey{}).(fanoutSignalWindow)
	if !ok {
		return err
	}
	return fanoutSignalReadError(window.parent, rpc, window.deadline, err)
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
