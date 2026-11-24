package job

import (
	"context"
	"errors"
	"time"
)

// Snapshot 业务作用：观察节点、共同业务与独立心跳及元数据责任，不把外层消费流程重复计入业务在途数。
// 参数说明: 无。
// 返回：独立有界标量；Ready须当前完整权威成立，Paused只表示恢复等候，不授予执行权或清除未决。
func (n *RuntimeNode) Snapshot() (RuntimeNodeStatus, error) {
	if n == nil || n.state == nil {
		return RuntimeNodeStatus{}, ErrRuntimeNode
	}
	s := n.state
	s.mu.Lock()
	value := RuntimeNodeStatus{
		Started:       s.started,
		Active:        s.active,
		Ready:         s.ready,
		Starting:      s.starting,
		Cleaning:      s.cleaning,
		Calling:       s.calling,
		ControlActive: s.control,
		Unsettled:     s.unsettled,
	}
	touched, cleanupAttempted := s.touched, s.cleanupAttempted
	subscriptionCleanupPending := s.subscriptionCleanupPending
	s.mu.Unlock()
	r := s.registry
	r.mu.Lock()
	windowOK := r.checkLivenessLocked(time.Now()) == nil && !r.authorityStarted.IsZero()
	value.Registered = len(r.confirmedWorkers)
	value.Unregistered = r.unregistered
	value.CleanupPending = subscriptionCleanupPending || touched && !r.unregistered
	value.HeartbeatPending = r.pendingHeartbeat != nil
	confirmed := !r.registrationUncertain && r.pendingHeartbeat == nil && r.confirmedState == "ACTIVE" && len(r.confirmedWorkers) == len(r.declarations)
	registrationPending := r.registrationUncertain && !r.unregistered
	r.mu.Unlock()
	domain, _ := (&RuntimeHandlerExecutor{state: s.domain}).Status()
	heartbeat, _ := (&HeartbeatLoop{state: s.heartbeat}).Snapshot()
	value.Inflight = domain.Active
	value.Stopped = s.admission.closed()
	value.Calling = value.Calling || heartbeat.Calling
	value.Unsettled = value.Unsettled || domain.Unsettled || heartbeat.Unsettled || registrationPending
	if s.consumer != nil {
		consumer, _ := (&DispatchConsumer{state: s.consumer}).Status()
		value.Calling = value.Calling || consumer.Active != 0
		value.OrdinaryWorkers = s.dispatch.workers
	}
	if s.notifications != nil {
		notifications, _ := (&FanoutNotificationConsumer{state: s.notifications}).Status()
		value.Calling = value.Calling || notifications.Active != 0 || notifications.Resolving != 0
		value.FanoutWorkers = s.signals.workers
	}
	if s.maintenance != nil {
		maintenance, _ := (&MaintenanceLoop{state: s.maintenance}).Snapshot()
		value.Calling = value.Calling || maintenance.Calling
		value.Unsettled = value.Unsettled || maintenance.Unsettled
	}
	value.Ready = value.Ready && value.Active && !value.Stopped && windowOK && confirmed && heartbeat.Active && !heartbeat.Stopped
	if s.heartbeat.recoverable {
		phase, _, _, err := supervisedConsumerPhase(r, s.heartbeat)
		value.Paused = value.Active && !value.Stopped && err == nil && phase == fanoutSignalPaused
		value.Ready = value.Ready && err == nil && phase == fanoutSignalReady
	}
	value.Unsettled = value.Unsettled || value.CleanupPending && cleanupAttempted && !value.Cleaning
	return value, nil
}

// unregisterRuntimeMetadata 业务作用：在全部节点发布者真正退出后只撤销原完整身份的已知成员与元数据。
// 参数说明：
// - ctx：该次独立清理预算，不使用已取消的工作ctx跳过清理。
// 返回：原注册表的已知注销或固定错误；不改变业务、心跳及装配层的独立未决账。
func (s *runtimeNodeState) unregisterRuntimeMetadata(ctx context.Context) error {
	_, err := (&ExecutorRegistry{state: s.registry}).Unregister(ctx)
	return err
}

// CleanupMetadata 业务作用：在旧节点全部真实 idle 后接续自有订阅和原登记清理，不重放业务或恢复节点。
// 参数说明：
// - ctx：存活且剩余最多30秒的清理调用预算。
// 返回：原注销确认及本节点未决状态；并发节点或维护拒绝。控制及最终日志退出前保留profile占用，任务未知不因清理消失。
func (n *RuntimeNode) CleanupMetadata(ctx context.Context) (err error) {
	if n == nil || n.state == nil {
		return ErrRuntimeNode
	}
	if err = layoutCallContext(ctx); err != nil {
		return err
	}
	s, p := n.state, n.state.profile
	p.maintenanceMu.Lock()
	s.mu.Lock()
	if s.active || s.control != 0 || s.cleanup || p.runtimeNode != nil && p.runtimeNode != s || p.ordinaryNode != nil || p.maintenanceLoop != nil {
		s.mu.Unlock()
		p.maintenanceMu.Unlock()
		return ErrRuntimeNodeBusy
	}
	if !s.started || !s.touched && !s.subscriptionCleanupPending {
		s.mu.Unlock()
		p.maintenanceMu.Unlock()
		return ErrRuntimeNodeStopped
	}
	// 旧清理及其日志仍是发布责任，不能在它退出前让新节点取得同profile的能力或维护权。
	p.runtimeNode = s
	s.cleanup, s.cleaning, s.calling = true, true, true
	s.control = 1
	s.idle = make(chan struct{})
	s.mu.Unlock()
	p.maintenanceMu.Unlock()
	defer s.endRuntimeNodeControl(false)
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			s.markRuntimeNodeUnknown()
			err = ErrRuntimeNodeUnknown
		}
		s.mu.Lock()
		s.cleanup, s.cleaning, s.calling, s.cleanupAttempted = false, false, false, true
		s.mu.Unlock()
		status, _ := n.Snapshot()
		if status.Unsettled {
			err = errors.Join(err, ErrRuntimeNodeUnsettled)
		}
		s.observeRuntimeNode(err, false)
	}()
	err = s.cleanupRuntimeResources(ctx)
	completed = true
	return err
}
