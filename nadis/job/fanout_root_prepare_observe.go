package job

import (
	"context"
	"errors"
	"log/slog"
)

// observeFanoutRootPrepare 业务作用：在保护已发布后记录根准备的有限结局，不把可解释回执恢复等同于旧未知意图已经收敛。
// 参数说明：
// - result：原严格解释的完整持久结局，未知时为空。
// - err：组件固定错误或控制上下文错误，不输出正文、根身份、token、快照或持久时刻。
// 返回：锁外有限gate日志，已知准备与采用INFO、可控拒绝WARN、保护或未知ERROR；不改变任何持久或本地权威。
func (s *runtimeProfileState) observeFanoutRootPrepare(result *FanoutRootPrepareResult, err error) {
	if err == nil && result != nil && result.description != nil {
		for index := range s.fanoutRootPrepare {
			if decision := s.fanoutRootPrepare[index].Recovery(); decision.Emit {
				jobLogger.Info("RedisJob fanout root preparation receipt recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_root_prepare", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		name, _ := result.description.Code.WireName()
		jobLogger.Info("RedisJob fanout root preparation confirmed", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_root_prepare", "outcome", name)
		return
	}
	if err == ErrSourceBusy {
		if decision := s.fanoutRootPrepareBusy.Failure(); decision.Emit {
			jobLogger.Warn("RedisJob fanout root preparation capacity refused", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_root_prepare", "reason", "capacity", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	index, reason, level := 0, "unavailable", slog.LevelError
	if err == ErrFanoutRootPrepareUnknown {
		reason = "unknown"
	} else if err == ErrFanoutRootPrepareRejected && result != nil && result.description != nil {
		code := result.description.Code
		index = int(code) - 1
		reason, _ = code.WireName()
		switch code {
		case FanoutRootPrepareStateMismatch, FanoutRootPrepareStaleOwner, FanoutRootPrepareJobDeleted,
			FanoutRootPrepareLeaseExpired, FanoutRootPrepareCancelled, FanoutRootPrepareRetentionLimit:
			level = slog.LevelWarn
		}
	} else if err == ErrLayoutContext || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		index, reason, level = 14, "context", slog.LevelWarn
	}
	if decision := s.fanoutRootPrepare[index].Failure(); decision.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob fanout root preparation refused", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_root_prepare", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// recoverFanoutRootPrepareCapacity 业务作用：取得原来源真实额度后恢复根准备的容量观察，不抹去任何任务未知责任。
// 参数说明: 无。
// 返回：此前发生容量拒绝时输出带抑制数的INFO，否则无日志，不授予准备或完成权威。
func (s *runtimeProfileState) recoverFanoutRootPrepareCapacity() {
	if decision := s.fanoutRootPrepareBusy.Recovery(); decision.Emit {
		jobLogger.Info("RedisJob fanout root preparation capacity recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_root_prepare", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
