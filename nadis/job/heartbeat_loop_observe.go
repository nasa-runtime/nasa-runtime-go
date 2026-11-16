package job

import (
	"context"
	"errors"
	"log/slog"
)

// recoverHeartbeatLoopStart 业务作用：在完整登记后实际取得循环责任时记录之前的准入等待恢复，主控已独立监督窗口。
// 参数说明: 无。
// 返回：有限恢复事件；不清除未知或过期记录，不在控制锁内输出。
func (s *heartbeatLoopState) recoverHeartbeatLoopStart() {
	for _, index := range []int{3, 4} {
		if d := s.events[index].Recovery(); d.Emit {
			jobLogger.Info("RedisJob heartbeat loop admission recovered", "source_id", s.registry.profile.layout.source.id, "layout_id", s.registry.profile.layout.id, "loop_id", s.id, "operation", "heartbeat_loop", "reason_index", index, "suppressed", d.Suppressed, "event_sequence", d.Sequence)
		}
	}
}

// recoverHeartbeatLoopWait 业务作用：在真实idle且无未知持久事实时记录等待恢复，超时不能提前宣称排干。
// 参数说明: 无。
// 返回：最多一条带抑制数的锁外恢复事件，不撤销停止或清理责任。
func (s *heartbeatLoopState) recoverHeartbeatLoopWait() {
	if d := s.events[6].Recovery(); d.Emit {
		jobLogger.Info("RedisJob heartbeat loop wait recovered", "source_id", s.registry.profile.layout.source.id, "layout_id", s.registry.profile.layout.id, "loop_id", s.id, "operation", "heartbeat_loop", "suppressed", d.Suppressed, "event_sequence", d.Sequence)
	}
}

// observeHeartbeatLoop 业务作用：记录本owner真实终态及固定有限故障，不把停止、ACK或取消等同于远端注销及Handler排干。
// 参数说明：
// - err：固定生命周期或持久失败类别，原始底层错误和请求材料不进入日志。
// - terminal：已受理Run的真实调用已排干，仍保留当前最终日志责任；拒绝和单次Wait不得冒充循环完成。
// 返回：锁外限频原因及完整确认计数；正常取消不升级故障，未知事实和真正异常保持ERROR。
func (s *heartbeatLoopState) observeHeartbeatLoop(err error, terminal bool) {
	if errors.Is(err, context.Canceled) && !errors.Is(err, ErrHeartbeatLoopUnsettled) && !errors.Is(err, ErrExecutorAuthorityExpired) && !errors.Is(err, ErrHeartbeatLoopUnknown) {
		err = nil
	}
	if err != nil {
		index, reason, level := 0, "call_failed", slog.LevelError
		switch {
		case errors.Is(err, ErrHeartbeatLoopUnsettled) || errors.Is(err, ErrExecutorHeartbeatUnknown):
			index, reason = 1, "unsettled"
		case errors.Is(err, ErrExecutorAuthorityExpired):
			index, reason, level = 2, "authority_expired", slog.LevelWarn
		case errors.Is(err, ErrHeartbeatLoopBusy) || errors.Is(err, ErrExecutorRegistryBusy):
			index, reason, level = 3, "owner_busy", slog.LevelWarn
		case errors.Is(err, ErrHeartbeatLoopUnconfirmed):
			index, reason, level = 4, "unconfirmed", slog.LevelWarn
		case errors.Is(err, ErrHeartbeatLoopStopped) || errors.Is(err, ErrExecutorWithdrawn):
			index, reason, level = 5, "admission_closed", slog.LevelWarn
		case errors.Is(err, context.DeadlineExceeded):
			index, reason, level = 6, "wait_timeout", slog.LevelWarn
		}
		if d := s.events[index].Failure(); d.Emit {
			jobLogger.Log(context.Background(), level, "RedisJob heartbeat loop stopped or refused", "source_id", s.registry.profile.layout.source.id, "layout_id", s.registry.profile.layout.id, "loop_id", s.id, "operation", "heartbeat_loop", "reason", reason, "suppressed", d.Suppressed, "event_sequence", d.Sequence)
		}
	}
	if !terminal {
		return
	}
	s.mu.Lock()
	attempts, acknowledged := s.attempts, s.acknowledged
	s.mu.Unlock()
	jobLogger.Info("RedisJob heartbeat loop actually stopped", "source_id", s.registry.profile.layout.source.id, "layout_id", s.registry.profile.layout.id, "loop_id", s.id, "operation", "heartbeat_loop", "attempts", attempts, "acknowledged", acknowledged)
}
