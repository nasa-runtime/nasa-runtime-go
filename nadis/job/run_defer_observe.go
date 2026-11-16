package job

import (
	"context"
	"log/slog"
)

// observeRunDefer 业务作用：记录普通延后的固定持久结局、保护拒绝及未知责任，消息正文不进入诊断。
// 参数说明：
// - result：完整已知回执，Unknown为nil。
// - err：组件固定错误，不展开任意错误正文。
// 返回：锁外有界事件，取消不推断命令已经退出，来源容量由实际调用继续保留。
func (s *runtimeProfileState) observeRunDefer(result *RunDeferResult, err error) {
	if err == ErrLayoutContext || err == ErrRunDeferRequest {
		return
	}
	if err == ErrSourceBusy {
		if decision := s.runDeferBusy.Failure(); decision.Emit {
			jobLogger.Warn("RedisJob run deferral capacity refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "run_defer",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	if err != nil {
		index, reason, level := 0, "unknown", slog.LevelError
		if result != nil && result.description != nil {
			index = int(result.description.Code)
			reason, _ = result.description.Code.WireName()
		} else if err != ErrRunDeferUnknown {
			index, reason, level = 8, "confirmation", slog.LevelWarn
		}
		if decision := s.runDefer[index].Failure(); decision.Emit {
			jobLogger.Log(context.Background(), level, "RedisJob run deferral refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "run_defer",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	if result.description.Code == RunDeferStale {
		jobLogger.Debug("RedisJob stale dispatch acknowledged", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "run_defer")
		return
	}
	for index := range s.runDefer {
		if decision := s.runDefer[index].Recovery(); decision.Emit {
			jobLogger.Info("RedisJob run deferral recovered",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "run_defer",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
	name, _ := result.description.Code.WireName()
	jobLogger.Info("RedisJob run deferred or deletion completed", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "run_defer", "outcome", name)
}

// recoverRunDeferCapacity 业务作用：在真实取得来源额度后记录有限容量恢复，不能从取消或候选请求推断健康。
// 参数说明: 无。
// 返回：有历史拒绝时输出INFO与抑制数，否则静默；来源额度仍保留至真实调用退出。
func (s *runtimeProfileState) recoverRunDeferCapacity() {
	if decision := s.runDeferBusy.Recovery(); decision.Emit {
		jobLogger.Info("RedisJob run deferral capacity recovered",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "run_defer",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
}
