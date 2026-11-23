package job

import (
	"context"
	"log/slog"
)

// observeRunCancel 业务作用：记录取消受理、持久保护拒绝及未知责任，日志不把受理信号夸大为业务已停止。
// 参数说明：
// - result：已确认的普通回执；原生桶未决时仍可能有普通受理回执。
// - err：组件固定错误，不格式化任意底层正文。
// 返回：锁外有限事件；原调用持续保留来源额度至日志退出，不记录任务、Run、token或摘要。
func (s *runtimeProfileState) observeRunCancel(result *RunCancelResult, err error) {
	if err == ErrLayoutContext || err == ErrRunCancelInput {
		return
	}
	if err == ErrSourceBusy {
		if d := s.runCancelBusy.Failure(); d.Emit {
			jobLogger.Warn("RedisJob run cancellation capacity refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "run_cancel",
				"suppressed", d.Suppressed,
				"event_sequence", d.Sequence,
			)
		}
		return
	}
	if err != nil {
		index, reason, level := 0, "unknown", slog.LevelError
		if err != ErrRunCancelUnknown {
			if result != nil && result.description != nil && result.description.Code != RunCancelOK {
				index = int(result.description.Code)
				reason, _ = result.description.Code.WireName()
			} else {
				index, reason, level = 8, "confirmation", slog.LevelWarn
			}
		}
		if d := s.runCancel[index].Failure(); d.Emit {
			jobLogger.Log(context.Background(), level, "RedisJob run cancellation unavailable",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "run_cancel",
				"reason", reason,
				"suppressed", d.Suppressed,
				"event_sequence", d.Sequence,
			)
		}
		return
	}
	if result.description.Code != RunCancelOK {
		jobLogger.Debug("RedisJob run cancellation already settled or absent",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "run_cancel",
		)
		return
	}
	for index := range s.runCancel {
		if d := s.runCancel[index].Recovery(); d.Emit {
			jobLogger.Info("RedisJob run cancellation recovered",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "run_cancel",
				"suppressed", d.Suppressed,
				"event_sequence", d.Sequence,
			)
		}
	}
	jobLogger.Info("RedisJob run cancellation accepted",
		"source_id", s.layout.source.id,
		"layout_id", s.layout.id,
		"operation", "run_cancel",
		"has_wake", result.description.HasWake,
	)
}

// recoverRunCancelCapacity 业务作用：在真实借到来源额度后报告取消容量恢复，不提前释放尚有日志或I/O的责任。
// 参数说明: 无。
// 返回：有历史拒绝时输出有限恢复事件；额度继续保留至本次真实退出。
func (s *runtimeProfileState) recoverRunCancelCapacity() {
	if d := s.runCancelBusy.Recovery(); d.Emit {
		jobLogger.Info("RedisJob run cancellation capacity recovered",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "run_cancel",
			"suppressed", d.Suppressed,
			"event_sequence", d.Sequence,
		)
	}
}
