package job

import (
	"context"
	"errors"
)

// Run 业务作用：在完整登记及首心跳后开放节点，保留所有阶段真实退出与最后一次元数据注销责任。
// 参数说明：
// - ctx：节点生命期协作取消及可选总期限，启动与清理另有独立预算。
// 返回：正常排干并清理成功时nil；失败保留各阶段固定原因，真正未决附ErrRuntimeNodeUnsettled。取消不交还仍活动的owner。
func (n *RuntimeNode) Run(ctx context.Context) (err error) {
	if n == nil || n.state == nil {
		return ErrRuntimeNode
	}
	if ctx == nil || ctx.Err() != nil {
		return ErrLayoutContext
	}
	s := n.state
	if s.admission.closed() {
		return ErrRuntimeNodeStopped
	}
	if s.managedSubscription == nil && !s.runtimeSubscriptionReady() {
		// 不能先发布ACTIVE能力再等待借用订阅就绪，否则远端快照可能选中无法接收的进程。
		return ErrRuntimeNodeSubscription
	}
	if err = s.reserveRuntimeNode(); err != nil {
		return err
	}
	defer s.endRuntimeNodeControl(true)
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			s.markRuntimeNodeUnknown()
			err = errors.Join(err, ErrRuntimeNodeUnknown)
		}
		status, _ := n.Snapshot()
		if status.Unsettled {
			err = errors.Join(err, ErrRuntimeNodeUnsettled)
		}
		s.observeRuntimeNode(err, true)
	}()
	err = s.runRuntimeNode(ctx)
	completed = true
	return err
}

// reserveRuntimeNode 业务作用：在任何发布前保留同profile唯一节点及维护归属，避免两种装配并行推进持久状态。
// 参数说明: 无。
// 返回：单生命期取得占用时nil；已停、重启或其它节点/维护占用时拒绝，不访问Redis。
func (s *runtimeNodeState) reserveRuntimeNode() error {
	p := s.profile
	p.maintenanceMu.Lock()
	defer p.maintenanceMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.admission.closed() || s.started && !s.active {
		return ErrRuntimeNodeStopped
	}
	// 唯一占用覆盖启动、旧业务、注销和外层控制日志，不能以一条子链空闲提前移交。
	if s.active || s.control != 0 || p.runtimeNode != nil || p.ordinaryNode != nil || p.maintenanceLoop != nil {
		return ErrRuntimeNodeBusy
	}
	p.runtimeNode = s
	s.started, s.active, s.starting = true, true, true
	s.control = 1
	s.idle = make(chan struct{})
	return nil
}

// beginRuntimeNodeControl 业务作用：在有效外层控制进入任何诊断之前保留等待责任，不以Run返回代替该控制真实结束。
// 参数说明: 无。
// 返回：新增一份本节点控制，不取得其它节点或业务容量。
func (s *runtimeNodeState) beginRuntimeNodeControl() {
	s.mu.Lock()
	if s.control == 0 {
		s.idle = make(chan struct{})
	}
	s.control++
	s.mu.Unlock()
}

// endRuntimeNodeControl 业务作用：在真实控制及其日志结束后发布idle，最后责任退出才解除同profile占用。
// 参数说明：
// - run：本次结束的是节点Run时为真，同时封闭其生命期标量。
// 返回：减少本次控制；不清除未决或重新开放准入。
func (s *runtimeNodeState) endRuntimeNodeControl(run bool) {
	p := s.profile
	p.maintenanceMu.Lock()
	s.mu.Lock()
	if run {
		s.active, s.starting, s.ready, s.cleaning, s.calling = false, false, false, false, false
	}
	s.control--
	if s.control == 0 {
		close(s.idle)
		if p.runtimeNode == s && !s.subscriptionCleanupPending {
			p.runtimeNode = nil
		}
	}
	s.mu.Unlock()
	p.maintenanceMu.Unlock()
}

// StopAdmission 业务作用：先关闭全节点新工作并冻结永久排干意图，原合法业务及续租保留到真实退出。
// 参数说明: 无。
// 返回：本地幂等停止及其诊断真正返回后nil；不关闭借用订阅、客户端或伪造注销。
func (n *RuntimeNode) StopAdmission() error {
	if n == nil || n.state == nil {
		return ErrRuntimeNode
	}
	s := n.state
	s.beginRuntimeNodeControl()
	defer s.endRuntimeNodeControl(false)
	changed := s.admission.close()
	s.reportRuntimeInflight()
	if changed {
		s.logRuntimeNodeStopped()
	}
	return nil
}

// Wait 业务作用：等待本节点全部实际控制、业务及日志结束，取消等待不交接仍被占用的节点。
// 参数说明：
// - ctx：本次等待预算，可无deadline；当前idle不阻止尚未启动的节点以后Run。
// 返回：实际idle且无未决时nil；取消返回ctx错误，真实未决返回ErrRuntimeNodeUnsettled，不代替检查Run的固定失败。
func (n *RuntimeNode) Wait(ctx context.Context) error {
	if n == nil || n.state == nil {
		return ErrRuntimeNode
	}
	if ctx == nil {
		return ErrLayoutContext
	}
	s := n.state
	s.mu.Lock()
	idle := s.idle
	s.mu.Unlock()
	select {
	case <-idle:
		status, err := n.Snapshot()
		if err != nil {
			return err
		}
		if status.Unsettled {
			return ErrRuntimeNodeUnsettled
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// RecoverSubscription 业务作用：在同节点仍活跃时显式请求原监督正式采用候选订阅，不绕过永久停止或重建客户端。
// 参数说明：
// - ctx：存活且剩余最多30秒的恢复调用预算。
// - replacement：同profile和完整身份的更高代次已ACK订阅，借用资源仍由宿主管理。
// 返回：原监督的已知恢复事实或固定拒绝，启动尚未结束时Busy；完整控制及日志计入节点Wait，未知不自动重发。
func (n *RuntimeNode) RecoverSubscription(ctx context.Context, replacement *FanoutSubscription) (result FanoutHeartbeatRecoveryResult, err error) {
	if n == nil || n.state == nil {
		return result, ErrRuntimeNode
	}
	if layoutCallContext(ctx) != nil {
		return result, ErrLayoutContext
	}
	s := n.state
	p := s.profile
	p.maintenanceMu.Lock()
	s.mu.Lock()
	if !s.heartbeat.recoverable || s.managedSubscription != nil {
		s.mu.Unlock()
		p.maintenanceMu.Unlock()
		return result, ErrFanoutHeartbeatRecovery
	}
	if s.starting {
		// 首次启动尚未交付完整运行资格，不能与初始订阅检查并行发布另一代会话。
		s.mu.Unlock()
		p.maintenanceMu.Unlock()
		return result, ErrRuntimeNodeBusy
	}
	if !s.active || !s.ready || s.admission.closed() || p.runtimeNode != s {
		s.mu.Unlock()
		p.maintenanceMu.Unlock()
		return result, ErrRuntimeNodeStopped
	}
	s.control++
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
	}()
	result, err = (&FanoutHeartbeatSupervisor{state: s.heartbeat}).RecoverSubscription(ctx, replacement)
	completed = true
	return result, err
}

// markRuntimeNodeUnknown 业务作用：在控制异常展开时先关闭全节点并保留本装配层未决，不伪造某一任务的Raw领取。
// 参数说明: 无。
// 返回：永久关闭及独立控制未决，不释放其它真实责任或清除元数据。
func (s *runtimeNodeState) markRuntimeNodeUnknown() {
	s.admission.failed.Store(true)
	s.admission.close()
	s.mu.Lock()
	s.unsettled = true
	s.mu.Unlock()
	s.reportRuntimeInflight()
}
