package job

import (
	"context"
	"time"
)

type runtimeNodeCall struct {
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

type runtimeNodeChild struct {
	done chan struct{}
	err  error
}

// startRuntimeNodeChild 业务作用：保留固定子owner及全部退出日志的真实责任，启动屏障关闭后仍须复验共同准入。
// 参数说明：
// - ctx：该子owner独立的协作取消，排干心跳不继承业务侧取消。
// - barrier：完整登记或首次心跳确认后的单次启动屏障。
// - run：原私有子owner的同步入口，不调用外部自定义控制函数。
// 返回：唯一真实完成通知；子owner意外退出先关闭整个节点新业务，不丢弃其固定错误。
func (s *runtimeNodeState) startRuntimeNodeChild(ctx context.Context, barrier <-chan struct{}, run func(context.Context) error) *runtimeNodeChild {
	child := &runtimeNodeChild{done: make(chan struct{})}
	if run == nil {
		// 缺席角色没有实际发布者，它的完成通知不能被解释为运行节点已经失去子owner。
		close(child.done)
		return child
	}
	go func() {
		completed := false
		defer func() {
			if !completed {
				_ = recover()
				child.err = ErrRuntimeNodeUnknown
				s.markRuntimeNodeUnknown()
			}
			if child.err != nil {
				s.admission.failed.Store(true)
			}
			// 子owner的真实退出永远不是继续开放其它阶段的依据，关闭通知先于交付错误。
			s.admission.close()
			s.reportRuntimeInflight()
			close(child.done)
		}()
		select {
		case <-barrier:
			if !s.admission.closed() && ctx.Err() == nil {
				child.err = run(ctx)
			}
		case <-s.admission.done:
		case <-ctx.Done():
		}
		completed = true
	}()
	return child
}

// startRuntimeNodeCall 业务作用：把启动或注销的全部真实I/O及日志放入唯一可join调用，主控独立监督期限和准入。
// 参数说明：
// - parent：只继承原生命期的值，不让已取消的业务上下文跳过注销。
// - operation：本装配层固定的启动或注销步骤，共享一次最多30秒总预算。
// 返回：包含实际期限及完成通知的唯一调用；异常先关闭准入，完成前仍保留Calling责任。
func (s *runtimeNodeState) startRuntimeNodeCall(parent context.Context, operation func(context.Context) error) *runtimeNodeCall {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), MaxLayoutCallTimeout)
	call := &runtimeNodeCall{
		ctx:    ctx,
		cancel: cancel,
		done:   make(chan struct{}),
	}
	s.mu.Lock()
	s.calling = true
	s.mu.Unlock()
	go func() {
		completed := false
		defer func() {
			if !completed {
				_ = recover()
				call.err = ErrRuntimeNodeUnknown
				s.markRuntimeNodeUnknown()
			}
			if call.err != nil {
				s.admission.close()
			}
			close(call.done)
		}()
		call.err = operation(ctx)
		completed = true
	}()
	return call
}

// runtimeStartup 业务作用：完整登记全部原绑定，再等待首次心跳真实确认，复验未停止后才启动消费与维护。
// 参数说明：
// - ctx：包括启动日志、全量登记、首次心跳及生效日志的共同预算。
// - registered：全部登记及日志真实退出后的私有心跳屏障。
// - ready：首次心跳完整确认后的私有业务屏障。
// 返回：启动及生效日志完成时成功，任一拒绝或迟到确认停止后续阶段，不管理共享定义或重发未知登记。
func (s *runtimeNodeState) runtimeStartup(ctx context.Context, registered, ready chan struct{}) error {
	s.recoverRuntimeNode(1)
	jobLogger.Info("RedisJob runtime node started", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "node_id", s.id, "operation", "runtime_node", "capabilities", len(s.registry.declarations))
	// 策略不兼容时在登记执行者和确认订阅前停止，避免将不可工作的节点交给远端调度。
	if err := s.profile.probeLuaKeyAccess(ctx); err != nil {
		return err
	}
	if s.subscriptionPlan != nil {
		if err := s.openRuntimeNodeSubscription(ctx, s.managedSubscription); err != nil {
			return err
		}
		if err := s.runtimeStartupAdmission(ctx); err != nil {
			return err
		}
	}
	r := &ExecutorRegistry{state: s.registry}
	for _, declaration := range s.registry.declarations {
		if err := s.runtimeStartupAdmission(ctx); err != nil {
			return err
		}
		s.mu.Lock()
		// 从第一次登记调用前保留全量注销责任，不把丢失回执误判为没有发布成员。
		s.touched = true
		s.mu.Unlock()
		if _, err := r.Register(ctx, &ExecutorDeclaration{state: declaration}, ExecutorActive); err != nil {
			return err
		}
	}
	if err := s.runtimeStartupAdmission(ctx); err != nil {
		return err
	}
	close(registered)
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := s.runtimeStartupAdmission(ctx); err != nil {
			return err
		}
		s.heartbeat.mu.Lock()
		confirmed := s.heartbeat.active && !s.heartbeat.stopped && s.heartbeat.acknowledged != 0 && s.heartbeat.intent == ExecutorActive && !s.heartbeat.lost && !s.heartbeat.explicitDrain
		s.heartbeat.mu.Unlock()
		if confirmed {
			// 最后的完整确认与不可逆门禁共同成立才发布Ready，迟到ACK不能重新开放已停止的节点。
			s.mu.Lock()
			if s.admission.closed() || ctx.Err() != nil {
				s.mu.Unlock()
				return ErrRuntimeNodeStopped
			}
			s.ready = true
			s.mu.Unlock()
			close(ready)
			jobLogger.Info("RedisJob runtime node ready", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "node_id", s.id, "operation", "runtime_node")
			return s.runtimeStartupAdmission(ctx)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.admission.done:
			return ErrRuntimeNodeStopped
		case <-ticker.C:
		}
	}
}

// runtimeStartupAdmission 业务作用：每次启动外部动作前后复验节点终态、总预算与已采用的原节点窗口。
// 参数说明：
// - ctx：启动共享预算，不为各Worker登记重置。
// 返回：仍可继续时nil；初次登记前允许尚无窗口，已有窗口耗尽则先永久关门再拒绝。
func (s *runtimeNodeState) runtimeStartupAdmission(ctx context.Context) error {
	if s.admission.closed() {
		return ErrRuntimeNodeStopped
	}
	if err := layoutCallContext(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	recoveryStarted := s.ready && s.subscriptionPlan != nil
	s.mu.Unlock()
	// 启动屏障开放后，自有订阅的新断线由持续监督接管，旧启动检查不能把临时暂停变成永久退出。
	if !recoveryStarted && !s.runtimeSubscriptionReady() {
		return ErrRuntimeNodeSubscription
	}
	s.registry.mu.Lock()
	err := s.registry.checkLivenessLocked(time.Now())
	s.registry.mu.Unlock()
	return err
}

// runtimeSubscriptionReady 业务作用：从原监督锁内捕获当前订阅，再独立复验旧窗口，避免正式采用与启动观察竞争引用。
// 参数说明: 无。
// 返回：普通节点没有订阅时为true，Fanout须当前全部ACK且健康；不Open或主动Close借用会话，不持心跳锁运行会话检查。
func (s *runtimeNodeState) runtimeSubscriptionReady() bool {
	s.heartbeat.mu.Lock()
	subscription := s.heartbeat.subscription
	s.heartbeat.mu.Unlock()
	return subscription == nil || subscription.ready()
}
