package job

import (
	"context"
	"errors"
	"time"
)

const subscriptionRecoveryPollInterval = 5 * time.Millisecond

// runRuntimeSubscriptionRecovery 业务作用：监督节点自有订阅的当前代次，失联后按预算建立和采用更高代次。
// 参数说明：
// - ctx：停止新准入时取消的恢复生命期，既有业务仍使用原节点窗口。
// 返回：正常停止或最后实际固定失败。已发送未知保持原心跳责任，任何未采用的会话仍属于节点。
func (s *runtimeNodeState) runRuntimeSubscriptionRecovery(ctx context.Context) error {
	plan := &FanoutSubscriptionPlan{state: s.subscriptionPlan}
	var budget runtimeControlRetryBudget
	for {
		s.heartbeat.mu.Lock()
		current := s.heartbeat.subscription
		s.heartbeat.mu.Unlock()
		select {
		case <-s.admission.done:
			return nil
		case <-ctx.Done():
			return nil
		case <-current.bad:
		}
		// 旧代有持久排干确认后才接续连接。心跳 owner 持续保护旧业务和登记有效期。
		if err := s.waitRuntimeSubscriptionDraining(ctx); err != nil {
			if err == ErrRuntimeNodeStopped {
				return nil
			}
			return err
		}
		if err := s.closeRuntimeNodeSubscription(); err != nil {
			return err
		}
		if err := s.restoreRuntimeSubscription(ctx, plan, &budget); err != nil {
			if err == ErrRuntimeNodeStopped {
				return nil
			}
			return err
		}
	}
}

// restoreRuntimeSubscription 业务作用：在单一恢复窗口内有限建立真实候选，完成持久 ACTIVE 与本地代次交接后恢复新准入。
// 参数说明：
// - ctx：本节点恢复生命期，停止时不再开启新候选。
// - plan：原私有节点与固定桶的订阅计划。
// - budget：跨多次断线保留失败窗口的原监督账。
// 返回：正式采用时成功。预算耗尽、失权、关闭失败和持久未决交付原固定错误。
func (s *runtimeNodeState) restoreRuntimeSubscription(ctx context.Context, plan *FanoutSubscriptionPlan, budget *runtimeControlRetryBudget) error {
	lastFailure := ErrFanoutSubscriptionUnavailable
	for {
		if !runtimeSubscriptionRecoveryWaiting(ctx, s.admission.done, 0) {
			return ErrRuntimeNodeStopped
		}
		delay, first := budget.recordFailure(time.Now())
		if delay == 0 {
			return lastFailure
		}
		if first {
			jobLogger.Warn("RedisJob subscription recovery backing off", "source_id", s.profile.layout.source.id,
				"layout_id", s.profile.layout.id, "node_id", s.id, "operation", "subscription_recovery")
		}
		if !runtimeSubscriptionRecoveryWaiting(ctx, s.admission.done, delay) {
			return ErrRuntimeNodeStopped
		}
		if err := s.waitRuntimeSubscriptionDraining(ctx); err != nil {
			return err
		}
		candidate, err := plan.NewSubscription()
		if err != nil {
			return err
		}
		err = func() error {
			call, cancel := context.WithTimeout(ctx, MaxLayoutCallTimeout)
			defer cancel()
			return s.openRuntimeNodeSubscription(call, candidate)
		}()
		if err == nil {
			err = s.adoptRuntimeSubscription(ctx, candidate)
			if err == nil {
				// 正式采用只恢复连续等待，较早的失败仍限制同一窗口的反复重连。
				budget.delay = 0
				jobLogger.Info("RedisJob runtime subscription recovered", "source_id", s.profile.layout.source.id,
					"layout_id", s.profile.layout.id, "node_id", s.id, "operation", "subscription_recovery")
				return nil
			}
		}
		// 未知心跳或失权不可换代重放。终止路径由节点关闭已保留的原候选。
		if errors.Is(err, ErrExecutorHeartbeatUnknown) || errors.Is(err, ErrHeartbeatLoopUnknown) ||
			errors.Is(err, ErrHeartbeatLoopUnsettled) || errors.Is(err, ErrExecutorAuthorityExpired) || errors.Is(err, ErrExecutorWithdrawn) {
			return err
		}
		if !runtimeSubscriptionRecoveryWaiting(ctx, s.admission.done, 0) &&
			(errors.Is(err, ErrHeartbeatLoopStopped) || errors.Is(err, context.Canceled) || errors.Is(err, ErrLayoutContext)) {
			return ErrRuntimeNodeStopped
		}
		if !errors.Is(err, ErrFanoutSubscriptionUnavailable) && !errors.Is(err, ErrSourceBusy) && !errors.Is(err, ErrFanoutHeartbeatRecoveryHeld) {
			return err
		}
		if err := s.closeRuntimeNodeSubscription(); err != nil {
			return err
		}
		lastFailure = err
	}
}

// waitRuntimeSubscriptionDraining 业务作用：只等待本节点当前连续心跳已经发布 DRAINING 且归还真实调用责任。
// 参数说明：
// - ctx：恢复生命期，暂停等待不延长节点现有权威窗口。
// 返回：真实可用排干确认、正常停止或原节点存活失败。
func (s *runtimeNodeState) waitRuntimeSubscriptionDraining(ctx context.Context) error {
	for runtimeSubscriptionRecoveryWaiting(ctx, s.admission.done, 0) {
		r, h := s.registry, s.heartbeat
		r.mu.Lock()
		h.mu.Lock()
		now := time.Now()
		err := r.checkLivenessLocked(now)
		stopped := h.stopped || h.explicitDrain
		// 仅本地暂停与尚在途的回执都不能成为重新发布 ACTIVE 的起点。
		confirmed := h.active && h.lost && h.intent == ExecutorDraining && !h.calling && h.recovery == nil &&
			r.heartbeatLoop == h && r.remainingLocked(now) > 0 && !r.active && r.confirmedState == "DRAINING" &&
			!r.unregistered && !r.registrationUncertain && r.pendingHeartbeat == nil && r.heartbeatBinding != nil
		h.mu.Unlock()
		r.mu.Unlock()
		if err != nil {
			return err
		}
		if stopped {
			return ErrRuntimeNodeStopped
		}
		if confirmed {
			return nil
		}
		if !runtimeSubscriptionRecoveryWaiting(ctx, s.admission.done, subscriptionRecoveryPollInterval) {
			break
		}
	}
	return ErrRuntimeNodeStopped
}

// adoptRuntimeSubscription 业务作用：使用原心跳的唯一权威入口提交候选资格，来源暂忙和未受理竞争继续观察。
// 参数说明：
// - ctx：停止关闭后的原恢复生命期。
// - candidate：节点拥有的、已收到全部频道 ACK 的私有更高代次。
// 返回：实际本地采用时成功。已受理的固定响应或未决不重放，节点失权保留原类别。
func (s *runtimeNodeState) adoptRuntimeSubscription(ctx context.Context, candidate *FanoutSubscription) error {
	supervisor := &FanoutHeartbeatSupervisor{state: s.heartbeat}
	for runtimeSubscriptionRecoveryWaiting(ctx, s.admission.done, 0) {
		result, err := func() (FanoutHeartbeatRecoveryResult, error) {
			call, cancel := context.WithTimeout(ctx, MaxLayoutCallTimeout)
			defer cancel()
			return supervisor.RecoverSubscription(call, candidate)
		}()
		if err == nil && result.Adopted {
			return nil
		}
		if err == nil {
			return ErrHeartbeatLoopUnconfirmed
		}
		if err != ErrSourceBusy && (result.Generation != 0 || err != ErrHeartbeatLoopBusy && err != ErrHeartbeatLoopUnconfirmed) {
			return err
		}
		// 这里还没有发送，或来源明确拒忙。继续观察同一个现存候选和当前权威，避免重复建立连接。
		if !runtimeSubscriptionRecoveryWaiting(ctx, s.admission.done, subscriptionRecoveryPollInterval) {
			break
		}
	}
	return ErrRuntimeNodeStopped
}

// runtimeSubscriptionRecoveryWaiting 业务作用：等待恢复退避或下一次本地复验，同时允许永久关闭打断等待。
// 参数说明：
// - ctx：恢复生命期的协作取消。
// - stopped：共同节点新准入的永久关闭通知。
// - delay：本次本地等待，零值仅复验当前准入。
// 返回：等待结束且尚可继续观察时为 true，停止或取消为 false。
func runtimeSubscriptionRecoveryWaiting(ctx context.Context, stopped <-chan struct{}, delay time.Duration) bool {
	if delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return false
		case <-stopped:
			return false
		case <-timer.C:
		}
	}
	select {
	case <-ctx.Done():
		return false
	case <-stopped:
		return false
	default:
		return true
	}
}
