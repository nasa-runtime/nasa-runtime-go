package job

import (
	"context"
	"log/slog"
)

// observeRunRenew 业务作用：以固定事件域记录普通持久续租的保护拒绝及未知写责任，不把回执恢复当成本地Handler已经开放。
// 参数说明：
// - result：完整已知回执，未知时为nil。
// - err：固定结局，不展开运行、执行器、消息、token或错误正文。
// 返回：锁外有界限频事件，正常非运行态不产生故障，源额度仍由真实调用保留至日志退出。
func (s *runtimeProfileState) observeRunRenew(result *RunRenewResult, err error) {
	if err == ErrLayoutContext || err == ErrRunRenewRequest {
		return
	}
	if err == ErrSourceBusy {
		if decision := s.runRenewBusy.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob run renewal capacity refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "run_renew",
				"reason", "capacity",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	if err != nil {
		index, reason, level := 0, "unknown", slog.LevelError
		if result != nil && result.description != nil {
			code := result.description.Code
			if code == RunRenewStateMismatch {
				return
			}
			index = int(code)
			reason, _ = code.WireName()
			level = slog.LevelWarn
			switch code {
			case RunRenewIdentityMismatch, RunRenewFencingRegression, RunRenewStorageMismatch, RunRenewClockMismatch:
				level = slog.LevelError
			}
		} else if err != ErrRunRenewUnknown {
			index, reason, level = 10, "confirmation", slog.LevelWarn
		}
		if decision := s.runRenew[index].Failure(); decision.Emit {
			jobLogger.Log(
				context.Background(), level, "RedisJob run renewal refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "run_renew",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for index := range s.runRenew {
		if decision := s.runRenew[index].Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob run renewal receipt recovered",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "run_renew",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
	name, _ := result.description.Code.WireName()
	jobLogger.Info(
		"RedisJob run renewal recorded",
		"source_id", s.layout.source.id,
		"layout_id", s.layout.id,
		"operation", "run_renew",
		"outcome", name,
	)
}
