package job

import (
	"context"
	"errors"
)

// openRuntimeNodeSubscription 业务作用：在节点已经保有装配权后建立自有订阅，记录候选责任后再尝试获取频道确认。
// 参数说明：
// - ctx：当前启动或恢复的原期限，包含实际底层连接及确认。
// - subscription：从同一个节点拥有的原计划建立、尚未打开的会话。
// 返回：取得完整当前确认时成功。停止、期限及打开失败禁止后续登记，已触达连接留待真实关闭。
func (s *runtimeNodeState) openRuntimeNodeSubscription(ctx context.Context, subscription *FanoutSubscription) error {
	s.mu.Lock()
	if s.admission.closed() {
		s.mu.Unlock()
		return ErrRuntimeNodeStopped
	}
	if err := layoutCallContext(ctx); err != nil {
		s.mu.Unlock()
		return err
	}
	// 在尝试获得连接前挂清理责任，慢拨号和丢失确认都不能被当作无资源退出。
	s.managedSubscription = subscription
	s.subscriptionCleanupPending = true
	s.mu.Unlock()
	if err := subscription.Open(ctx); err != nil {
		if s.admission.closed() && ctx.Err() == context.Canceled {
			return ErrRuntimeNodeStopped
		}
		return errors.Join(ErrRuntimeNodeSubscription, err)
	}
	return nil
}

// cleanupRuntimeResources 业务作用：先关闭运行节点拥有的会话，再撤销原完整执行器登记，避免连接仍在退出时移交所有权。
// 参数说明：
// - ctx：原登记注销预算，自有会话的真实关闭即使超时仍须等待该次尝试退出。
// 返回：有完整关闭和注销确认时成功。关闭失败保留精确旧会话及节点占用，可由原节点显式接续。
func (s *runtimeNodeState) cleanupRuntimeResources(ctx context.Context) error {
	if err := s.closeRuntimeNodeSubscription(); err != nil {
		return err
	}
	s.mu.Lock()
	touched := s.touched
	s.mu.Unlock()
	if touched {
		return s.unregisterRuntimeMetadata(ctx)
	}
	return nil
}

// closeRuntimeNodeSubscription 业务作用：等待当前自有会话的实际退出，只有物理关闭成立才允许取得另一代或清理登记。
// 参数说明: 无。
// 返回：当前没有连接责任或原会话已完全退出时成功。关闭失败保留同一会话供后续原资源清理。
func (s *runtimeNodeState) closeRuntimeNodeSubscription() error {
	s.mu.Lock()
	pending, owned := s.subscriptionCleanupPending, s.managedSubscription
	s.mu.Unlock()
	if !pending {
		return nil
	}
	subscription := owned.state
	// 关闭先撤销代次，再等待此次底层退出。结束通知不把关闭失败当成可移交。
	<-subscription.invalidate("closed")
	subscription.mu.Lock()
	closed := subscription.finished
	subscription.mu.Unlock()
	if !closed {
		return ErrFanoutSubscriptionCleanup
	}
	s.mu.Lock()
	s.subscriptionCleanupPending = false
	s.mu.Unlock()
	return nil
}
