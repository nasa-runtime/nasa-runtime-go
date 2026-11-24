package job

import "time"

// retryableMaintenanceRead 业务作用：只允许使用新观察接续明确的普通读取故障，保留持久写入和静态拒绝的边界。
// 参数说明: 无。
// 返回：原读取明确未交付可用材料时为 true。可见计划须区分传输失败与静态形状或合同拒绝。
func (c *maintenanceCycle) retryableMaintenanceRead() bool {
	switch c.err {
	case ErrScheduleScanRead, ErrRunDueScanRead, ErrRunRead:
		return true
	case ErrVisiblePromotionRead:
		return c.visibleReadUnavailable
	default:
		return false
	}
}

// recordMaintenanceReadFailure 业务作用：只对当前调度分片安排有界退避，使其它分片保留其实际轮询时刻。
// 参数说明：
// - index：本轮所用的原冻结分片下标。
// 返回：下一次只读观察的延迟，窗口预算耗尽时返回零，由当前轮次保留固定失败并停机。
func (s *maintenanceLoopState) recordMaintenanceReadFailure(index int) time.Duration {
	s.mu.Lock()
	delay, first := s.readRetry[index].recordFailure(time.Now())
	s.mu.Unlock()
	if first {
		jobLogger.Warn("RedisJob ordinary maintenance read backing off", "source_id", s.profile.layout.source.id,
			"layout_id", s.profile.layout.id, "loop_id", s.id, "operation", "maintenance_read")
	}
	return delay
}

// recoverMaintenanceRead 业务作用：完整推进后重置当前分片的连续退避，窗口内失败仍计入重启预算。
// 参数说明：
// - index：已完整推进的原冻结分片下标。
// 返回：最多输出一次真实恢复，独立维护循环沿原方式运行。
func (s *maintenanceLoopState) recoverMaintenanceRead(index int) {
	if len(s.readRetry) == 0 {
		return
	}
	s.mu.Lock()
	wasBackingOff := s.readRetry[index].delay != 0
	s.readRetry[index].delay = 0
	s.mu.Unlock()
	if wasBackingOff {
		jobLogger.Info("RedisJob ordinary maintenance read recovered", "source_id", s.profile.layout.source.id,
			"layout_id", s.profile.layout.id, "loop_id", s.id, "operation", "maintenance_read")
	}
}
