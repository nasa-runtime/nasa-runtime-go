package job

import (
	"context"
	"errors"
	"log/slog"
)

// recoverDispatchLoop 业务作用：在真实受理或排干证据出现后记录有限等待恢复，不重新开放已关闭的消费器。
// 参数说明：
// - index：内部固定事件位置，不由任务或任意错误派生。
// 返回：最多一个含抑制计数的锁外恢复事件，不清除消息或节点责任。
func (s *dispatchLoopState) recoverDispatchLoop(index int) {
	if d := s.events[index].Recovery(); d.Emit {
		jobLogger.Info("RedisJob dispatch loop receipt recovered", "source_id", s.consumer.catalog.profile.layout.source.id, "layout_id", s.consumer.catalog.profile.layout.id, "loop_id", s.id, "operation", "dispatch_loop", "reason_index", index, "suppressed", d.Suppressed, "event_sequence", d.Sequence)
	}
}

// observeDispatchLoop 业务作用：只记录固定故障与完整返回计数，拒绝及等待日志不能冒充消息已完成。
// 参数说明：
// - err：固定生命周期或消息责任错误，不记录原始错误、任务、Run或Stream。
// - terminal：全部worker和低层日志已经真实退出，仍保留当前最终日志责任。
// 返回：锁外有限事件及真实完成摘要；正常取消不升级故障，未知责任保持ERROR。
func (s *dispatchLoopState) observeDispatchLoop(err error, terminal bool) {
	if errors.Is(err, context.Canceled) && !errors.Is(err, ErrDispatchLoopUnsettled) && !errors.Is(err, ErrDispatchLoopUnknown) {
		err = nil
	}
	if err != nil {
		index, reason, level := 0, "loop_failed", slog.LevelError
		switch {
		case errors.Is(err, ErrDispatchLoopBusy):
			index, reason, level = 1, "owner_busy", slog.LevelWarn
		case errors.Is(err, ErrDispatchLoopUnknown):
			index, reason = 3, "worker_abnormal"
		case errors.Is(err, ErrDispatchLoopUnsettled):
			index, reason = 4, "messages_unsettled"
		case errors.Is(err, ErrHandlerAuthority):
			index, reason, level = 2, "node_unavailable", slog.LevelWarn
		case errors.Is(err, ErrDispatchLoopStopped):
			index, reason, level = 5, "admission_closed", slog.LevelWarn
		case errors.Is(err, context.DeadlineExceeded):
			index, reason, level = 7, "wait_timeout", slog.LevelWarn
		}
		if d := s.events[index].Failure(); d.Emit {
			jobLogger.Log(context.Background(), level, "RedisJob dispatch loop stopped or refused", "source_id", s.consumer.catalog.profile.layout.source.id, "layout_id", s.consumer.catalog.profile.layout.id, "loop_id", s.id, "operation", "dispatch_loop", "reason", reason, "suppressed", d.Suppressed, "event_sequence", d.Sequence)
		}
	}
	if terminal {
		s.mu.Lock()
		polls, received, invoked, finished := s.polls, s.received, s.invoked, s.finished
		s.mu.Unlock()
		jobLogger.Info("RedisJob dispatch loop workers actually exited", "source_id", s.consumer.catalog.profile.layout.source.id, "layout_id", s.consumer.catalog.profile.layout.id, "loop_id", s.id, "operation", "dispatch_loop", "polls", polls, "received", received, "invoked", invoked, "finish_receipts", finished)
	}
}
