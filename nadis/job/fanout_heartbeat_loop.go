package job

import "time"

// NewFanoutHeartbeatLoop 业务作用：把Fanout节点心跳绑定到原私有订阅，完整ACK前不能启动，订阅失效后只沿DRAINING排干。
// 参数说明：
// - subscription：同一私有profile及完整节点身份的一次性真实订阅，构造时可以尚未Open。
// 返回：未启动且无I/O的单生命期心跳句柄；空输入、来源或身份不同、没有Fanout声明时拒绝。Run仍复验全部ACK和完整ACTIVE登记；不接管订阅关闭、不自动重建或恢复ACTIVE。
func (r *ExecutorRegistry) NewFanoutHeartbeatLoop(subscription *FanoutSubscription) (*HeartbeatLoop, error) {
	if r == nil || r.state == nil {
		return nil, ErrExecutorRegistry
	}
	if subscription == nil || subscription.state == nil {
		return nil, ErrFanoutSubscription
	}
	s := subscription.state
	if s.plan.profile != r.state.profile || s.plan.identity.description != r.state.identity.description {
		return nil, ErrHeartbeatLoop
	}
	fanout := false
	for _, declaration := range r.state.declarations {
		fanout = fanout || declaration.description.FanoutCapable
	}
	if !fanout {
		return nil, ErrHeartbeatLoop
	}
	return newHeartbeatLoop(r.state, s), nil
}

// newHeartbeatLoop 业务作用：为普通或订阅绑定节点准备相同的串行控制域，构造不发布任何节点资格。
// 参数说明：
// - registry：已验证的原注册表，Run才竞争唯一owner。
// - subscription：Fanout入口的原私有会话；普通入口为nil。
// 返回：独立未启动句柄，保留真实调用与日志退出责任，不创建后台任务或借用连接。
func newHeartbeatLoop(registry *executorRegistryState, subscription *fanoutSubscriptionState) *HeartbeatLoop {
	idle := make(chan struct{})
	close(idle)
	return &HeartbeatLoop{state: &heartbeatLoopState{
		registry:     registry,
		id:           heartbeatLoopSequence.Add(1),
		intent:       ExecutorActive,
		idle:         idle,
		stop:         make(chan struct{}),
		wake:         make(chan struct{}, 1),
		subscription: subscription,
	}}
}

// syncFanoutHeartbeat 业务作用：独立于真实RPC和诊断复验订阅，失效后永久转为排干意图，不撤销已有任务租约。
// 参数说明: 无。
// 返回：首次发现本代次失效时true，主控可立即安排DRAINING；不重建订阅、不输出可能阻塞的日志。
func (s *heartbeatLoopState) syncFanoutHeartbeat() bool {
	s.mu.Lock()
	subscription := s.subscription
	s.mu.Unlock()
	if subscription == nil {
		return false
	}
	subscription.ready()
	s.mu.Lock()
	defer s.mu.Unlock()
	// 恢复可以在锁外健康复验期间完成，旧引用不得再改变新代次的状态。
	if s.subscription != subscription {
		return false
	}
	subscription.mu.Lock()
	defer subscription.mu.Unlock()
	return s.loseFanoutHeartbeatLocked()
}

// loseFanoutHeartbeatLocked 业务作用：在同会话失效锁内永久压低本owner的ACTIVE意图，后来ACK或替换会话不能重新开放。
// 参数说明: 无。
// 返回：首次失效转移为true；调用方同时持loop.mu和subscription.mu，不持锁输出或触发网络动作。
func (s *heartbeatLoopState) loseFanoutHeartbeatLocked() bool {
	if s.lost || s.subscription.currentGenerationLocked(s.generation) {
		return false
	}
	// 传输资格丢失只阻止新业务；节点仍按原连续修订发布DRAINING，已有任务由各自租约和旧窗口监督。
	s.lost, s.intent = true, ExecutorDraining
	return true
}

// freezeFanoutHeartbeat 业务作用：在请求构造前以原会话锁冻结逻辑状态，使启动诊断阻塞期间的断线不能再产生新的ACTIVE请求。
// 参数说明：
// - call：当前唯一真实周期，结果槽只在done关闭后被主控读取。
// 返回：更新本周期意图和一次有限断线诊断标记；已实际受理的旧请求保持原事实，下一周期使用DRAINING。
func (s *heartbeatLoopState) freezeFanoutHeartbeat(call *heartbeatLoopCall) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.subscription == nil {
		return
	}
	s.subscription.mu.Lock()
	defer s.subscription.mu.Unlock()
	s.loseFanoutHeartbeatLocked()
	if s.lost {
		call.intent = ExecutorDraining
	}
	if s.lost && !s.lossReported {
		s.lossReported, call.lost = true, true
	}
}

// fanoutHeartbeatAdmissionLocked 业务作用：在新Fanout业务准入前合取原订阅与心跳意图，禁止在途旧ACTIVE回执重新开放断线代次。
// 参数说明: 无。
// 返回：未绑定自动心跳时保留显式调用合同；绑定后仅原同代次仍活且意图ACTIVE时true。调用方持registry.mu，不影响已有业务的节点窗口。
func (r *executorRegistryState) fanoutHeartbeatAdmissionLocked() bool {
	s := r.heartbeatLoop
	if s == nil || s.subscription == nil {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.subscription.mu.Lock()
	defer s.subscription.mu.Unlock()
	return !s.stopped && !s.lost && s.intent == ExecutorActive && s.subscription.currentGenerationLocked(s.generation) &&
		r.remainingLocked(time.Now()) > 0
}
