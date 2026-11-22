package job

import (
	"context"
	"errors"
	"time"
)

// Snapshot 业务作用：合并节点与私有子阶段的真实责任，立即反映共同停止，不用注销成功掩盖任务未决。
// 参数说明: 无。
// 返回：独立标量；Ready只表示当前完整启动且原窗口未失权，正在进行的心跳期间不形成新准入证明。观察可能先发布过期保护，不执行Redis或日志。
func (n *OrdinaryNode) Snapshot() (OrdinaryNodeStatus, error) {
	if n == nil || n.state == nil {
		return OrdinaryNodeStatus{}, ErrOrdinaryNode
	}
	s := n.state
	s.mu.Lock()
	view := OrdinaryNodeStatus{
		Started:  s.started,
		Active:   s.active,
		Ready:    s.ready,
		Starting: s.starting,
		Cleaning: s.cleaning,
		Calling:  s.calling,
		Workers:  s.dispatch.workers,
	}
	touched, cleaning, cleanupAttempted := s.touched, s.cleanup, s.cleanupAttempted
	s.mu.Unlock()
	r := s.registry
	r.mu.Lock()
	windowOK := r.checkLivenessLocked(time.Now()) == nil && !r.authorityStarted.IsZero()
	view.Registered = len(r.confirmedWorkers)
	view.Unregistered = r.unregistered
	view.CleanupPending = touched && !r.unregistered
	confirmed := !r.registrationUncertain && r.pendingHeartbeat == nil && r.confirmedState == "ACTIVE"
	r.mu.Unlock()
	c, _ := (&DispatchConsumer{state: s.consumer}).Status()
	m, _ := (&MaintenanceLoop{state: s.maintenance}).Snapshot()
	h, _ := (&HeartbeatLoop{state: s.heartbeat}).Snapshot()
	d, _ := (&DispatchLoop{state: s.dispatch}).Snapshot()
	view.Calling = view.Calling || m.Calling || h.Calling || d.Calling != 0
	view.Inflight = c.Active
	view.Stopped = s.admission.closed()
	view.Cleaning = view.Cleaning || cleaning
	view.Calling = view.Calling || cleaning
	view.Ready = view.Ready && view.Active && !view.Stopped && windowOK && confirmed && view.Registered == len(r.declarations)
	view.Unsettled = s.admission.unsettled.Load() || c.Unsettled != 0 || m.Unsettled || view.CleanupPending && cleanupAttempted && !view.Cleaning
	return view, nil
}

// unregisterOrdinaryMetadata 业务作用：真实子owner全部退出后，只撤销原节点固定身份对应的全部成员坐标。
// 参数说明：
// - ctx：独立且最多30秒的清理预算，不受已经取消的业务上下文直接影响。
// 返回：完整OK或NOT_FOUND时成功，未知或保护拒绝保留待清理；不删除共享定义、Worker绑定或合同，不清任务未知。
func (s *ordinaryNodeState) unregisterOrdinaryMetadata(ctx context.Context) error {
	jobLogger.Info("RedisJob ordinary node metadata cleanup started", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "node_id", s.id, "operation", "ordinary_node")
	_, err := (&ExecutorRegistry{state: s.registry}).Unregister(ctx)
	return err
}

// CleanupMetadata 业务作用：节点真实idle后按原固定身份显式补充一次有界注销，保留未知调用及日志的实际责任。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的本次清理预算，不自动重试或延长期限。
// 返回：固定成员坐标完整撤销时成功，仍活动、未运行、竞争节点或其它清理拒绝；任务未决即使元数据已撤仍附ErrOrdinaryNodeUnsettled。不重新运行节点或关闭借用客户端。
func (n *OrdinaryNode) CleanupMetadata(ctx context.Context) (err error) {
	if n == nil || n.state == nil {
		return ErrOrdinaryNode
	}
	if err := layoutCallContext(ctx); err != nil {
		return err
	}
	s, p := n.state, n.state.profile
	p.maintenanceMu.Lock()
	s.mu.Lock()
	// 新节点或独立维护已开始发布时，旧成员清理不能并行撤销同profile的运行责任。
	if s.active || s.cleanup || p.ordinaryNode != nil || p.runtimeNode != nil || p.maintenanceLoop != nil {
		s.mu.Unlock()
		p.maintenanceMu.Unlock()
		return ErrOrdinaryNodeBusy
	}
	if !s.started || !s.touched {
		s.mu.Unlock()
		p.maintenanceMu.Unlock()
		return ErrOrdinaryNodeStopped
	}
	// 清理调用及最终日志仍占同profile节点责任，另一个节点不能在旧成员结果不明时先取得装配权。
	p.ordinaryNode, s.cleanup = s, true
	s.idle = make(chan struct{})
	s.mu.Unlock()
	p.maintenanceMu.Unlock()
	defer func() {
		p.maintenanceMu.Lock()
		s.mu.Lock()
		p.ordinaryNode, s.cleanup = nil, false
		close(s.idle)
		s.mu.Unlock()
		p.maintenanceMu.Unlock()
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			err = ErrOrdinaryNodeUnknown
		}
		view, _ := n.Snapshot()
		if view.CleanupPending || view.Unsettled {
			err = errors.Join(err, ErrOrdinaryNodeUnsettled)
		}
		s.observeOrdinaryNode(err, false)
	}()
	err = s.unregisterOrdinaryMetadata(ctx)
	completed = true
	return err
}
