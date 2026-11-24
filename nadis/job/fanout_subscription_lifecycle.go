package job

import (
	"context"
	"time"
)

// currentGenerationLocked 业务作用：在会话锁内核对完整ACK及全部旧健康窗口，使资格发布与代次失效互斥。
// 参数说明：
// - generation：实际受理时捕获的原非零代次，不接受公开描述重建的资格。
// 返回：当前同代次仍完整就绪时true；调用方必须持mu，不访问网络或日志，也不恢复过期窗口。
func (s *fanoutSubscriptionState) currentGenerationLocked(generation uint64) bool {
	if generation == 0 || s.invalid || !s.status.Ready || s.status.Generation != generation {
		return false
	}
	now := time.Now()
	for _, lane := range s.lanes {
		lane.mu.Lock()
		valid := now.Before(lane.validUntil)
		lane.mu.Unlock()
		if !valid {
			return false
		}
	}
	return true
}

// ready 业务作用：在交付资格前同步复验全部单调健康窗口，避免监督调度延迟留下过期Ready。
// 参数说明: 无。
// 返回：所有初始确认仍就绪且各桶旧窗口未经过时true；任一过期永久失效，不因后续PONG恢复。
func (s *fanoutSubscriptionState) ready() bool {
	s.mu.Lock()
	ready := s.status.Ready
	expired := false
	if ready {
		now := time.Now()
		for _, lane := range s.lanes {
			lane.mu.Lock()
			valid := now.Before(lane.validUntil)
			lane.mu.Unlock()
			if !valid {
				expired = true
				break
			}
		}
	}
	s.mu.Unlock()
	if expired {
		s.invalidate("expired")
	}
	return ready && !expired
}

// live 业务作用：在每次可能产生连接的步骤前检查本次会话没有失去接收资格。
// 参数说明: 无。
// 返回：尚未失效时true；不把初始化中的存活当作Ready。
func (s *fanoutSubscriptionState) live() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.invalid
}

// invalidate 业务作用：先永久关闭本代次，再安排拥有资源的清理，避免慢关闭留下可用旧消息。
// 参数说明：
// - reason：有限内部失败类别，不包含频道、连接地址、凭证或底层错误正文。
// 返回：当前清理尝试真实退出的通知。已确认关闭返回已完成通知，失败时可再次关闭精确原资源。
func (s *fanoutSubscriptionState) invalidate(reason string) <-chan struct{} {
	s.mu.Lock()
	if !s.invalid {
		s.invalid = true
		s.status.Ready = false
		s.status.Failure = reason
		close(s.bad)
	}
	if s.cleanupRunning {
		done := s.cleanupDone
		s.mu.Unlock()
		return done
	}
	if s.finished {
		s.mu.Unlock()
		return s.done
	}
	if !s.status.Started {
		s.status.Started = true
		close(s.opened)
	}
	s.cleanupRunning = true
	s.status.Active = true
	done := make(chan struct{})
	s.cleanupDone = done
	s.mu.Unlock()
	go s.cleanup()
	return done
}

// cleanup 业务作用：在所有实际连接与后台调用结束后解除profile独占，未定关闭不释放原责任。
// 参数说明: 无。
// 返回：成功时关闭done；底层关闭失败、panic或Goexit保留Active，后续Close可以重试。
func (s *fanoutSubscriptionState) cleanup() {
	defer func() {
		_ = recover()
		s.mu.Lock()
		s.cleanupRunning = false
		close(s.cleanupDone)
		s.mu.Unlock()
	}()
	// 初始化回调可能忽略取消；先关闭已取得的连接，再等实际初始化返回，不能用等待超时推定退出。
	s.mu.Lock()
	lanes := append([]*fanoutSubscriptionLane(nil), s.lanes...)
	s.mu.Unlock()
	for _, lane := range lanes {
		lane.closeWire()
	}
	<-s.opened
	s.mu.Lock()
	lanes = append([]*fanoutSubscriptionLane(nil), s.lanes...)
	s.mu.Unlock()
	settled := true
	for _, lane := range lanes {
		lane.closeWire()
		if lane.pubsub != nil {
			_ = lane.pubsub.Close()
		}
		if lane.client != nil {
			_ = lane.client.Close()
		}
		if !lane.closeWire() {
			settled = false
		}
	}
	if !settled {
		return
	}
	s.readers.Wait()
	profile := s.plan.profile
	profile.maintenanceMu.Lock()
	s.mu.Lock()
	if s.owned && profile.fanoutSubscription == s {
		profile.fanoutSubscription = nil
		s.owned = false
	}
	s.status.Active = false
	s.finished = true
	close(s.done)
	s.mu.Unlock()
	profile.maintenanceMu.Unlock()
}

// offer 业务作用：只向当前完整确认会话交付有界提示，接收端不得因业务排队阻塞失效监督。
// 参数说明：
// - bucket：原固定桶下标。
// - receipt：是否来自本次启动的回执频道。
// - payload：已通过线协议预算验证的通知内容。
// 返回：初始化提示直接舍弃；队列满时先关闭整代，持久恢复责任由宿主后续扫描承担。
func (s *fanoutSubscriptionState) offer(bucket uint32, receipt bool, payload string) {
	s.mu.Lock()
	if !s.status.Ready {
		s.mu.Unlock()
		return
	}
	d := FanoutSignalDescription{
		Generation: s.status.Generation,
		Bucket:     bucket,
		Receipt:    receipt,
		Payload:    payload,
	}
	select {
	case s.queue <- d:
		s.mu.Unlock()
	default:
		s.mu.Unlock()
		s.invalidate("overflow")
	}
}

// subscriptionContext 业务作用：为独立连接的每次监督写入提供固定上限，不继承已结束的初始化期限。
// 参数说明: 无。
// 返回：最长一个健康窗口的上下文和释放函数，调用结束后须取消。
func (l *fanoutSubscriptionLane) subscriptionContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), l.window)
}
