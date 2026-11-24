package nagrpc

import (
	"time"

	"google.golang.org/grpc"
)

// connectionDeadlineLocked 业务作用：选择该连接下一次失去新借用资格的单调时刻。
// 参数说明：
// - entry：已发布的实际连接，调用方持有池锁。
// 返回：年龄上限到期时刻。没有实际借用时，空闲到期更早则取空闲时刻。
func (s *discoveryPoolState) connectionDeadlineLocked(entry *discoveryPoolEntry) time.Time {
	deadline := entry.born.Add(s.options.MaxConnectionAge)
	idle := entry.idle.Add(s.options.IdleTimeout)
	if entry.users == 0 && idle.Before(deadline) {
		return idle
	}
	return deadline
}

// signalMonitor 业务作用：通知唯一监督者重新计算下一次收回期限。
// 参数说明: 无。
// 返回：只登记一个累积唤醒，借用和关闭均不等待计时任务。
func (s *discoveryPoolState) signalMonitor() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// monitorConnections 业务作用：使用一个可重设的计时器自动关闭空闲或达到年龄的连接。
// 参数说明: 无。
// 返回：关闭请求后结束原监督。仍有借用的条目由末次实际回调归还。
func (s *discoveryPoolState) monitorConnections() {
	defer s.finishMonitor()
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		next, closing, closed := s.collectExpiredConnections()
		for _, connection := range closing {
			s.closeConnection(connection)
		}
		if closed {
			return
		}
		var timed <-chan time.Time
		if next.IsZero() {
			timer.Stop()
		} else {
			timer.Reset(time.Until(next))
			timed = timer.C
		}
		select {
		case <-s.wake:
		case <-timed:
		}
	}
}

// collectExpiredConnections 业务作用：在同一锁内摘除过期条目并固定下一次检查时间。
// 参数说明: 无。
// 返回：下一截止时间、可立即物理关闭的一组原连接，以及监督是否应停止。
func (s *discoveryPoolState) collectExpiredConnections() (time.Time, []*grpc.ClientConn, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return time.Time{}, nil, true
	}
	var next time.Time
	var closing []*grpc.ClientConn
	now := time.Now()
	for _, entry := range s.entries {
		if entry.conn == nil {
			continue
		}
		deadline := s.connectionDeadlineLocked(entry)
		if !now.Before(deadline) {
			// 先收回新借用资格。在途回调保留实际使用权和容量直到归还。
			if connection := s.retireLocked(entry); connection != nil {
				closing = append(closing, connection)
			}
		} else if next.IsZero() || deadline.Before(next) {
			next = deadline
		}
	}
	return next, closing, false
}
