package job

import (
	"context"
	"log/slog"
)

// observeFanoutAttempt 业务作用：按固定事件域记录本地窗口、撤权及真实等待责任，保护状态在锁外输出前已经生效。
// 参数说明：
// - kind：内部固定事件序号，不使用Run、owner、token或任意错误正文扩张日志域。
// 返回：首次建立、续租及完成确认逐条INFO，其余有限事件保留抑制数；不持控制锁，不证明业务代码退出。
func (s *fanoutAttemptState) observeFanoutAttempt(kind uint8) {
	events := [...]struct {
		reason string
		level  slog.Level
	}{
		{
			"started",
			slog.LevelInfo,
		},
		{
			"expired",
			slog.LevelWarn,
		},
		{
			"busy",
			slog.LevelWarn,
		},
		{
			"revoked",
			slog.LevelWarn,
		},
		{
			"cancelled",
			slog.LevelInfo,
		},
		{
			"abnormal_exit",
			slog.LevelError,
		},
		{
			"wait_timeout",
			slog.LevelWarn,
		},
		{
			"renewal_ack",
			slog.LevelInfo,
		},
		{
			"completion_ack",
			slog.LevelInfo,
		},
	}
	if int(kind) >= len(events) {
		return
	}
	suppressed, sequence := uint64(0), uint64(0)
	if kind > 0 && kind != 7 && kind != 8 {
		decision := s.events[kind].Failure()
		if !decision.Emit {
			return
		}
		suppressed, sequence = decision.Suppressed, decision.Sequence
	}
	jobLogger.Log(context.Background(), events[kind].level, "RedisJob fanout attempt local authority",
		"source_id", s.profile.layout.source.id,
		"layout_id", s.profile.layout.id,
		"operation", "fanout_attempt",
		"reason", events[kind].reason,
		"suppressed", suppressed,
		"event_sequence", sequence,
	)
}

// observeFanoutAttemptRecovery 业务作用：在真实容量或等待恢复后交付固定事件的抑制摘要，不把永久撤权误记为恢复。
// 参数说明：
// - kind：仅接受busy或wait_timeout内部域。
// 返回：存在未报告拒绝时锁外INFO，其他状态不输出恢复、不重新开放本地窗口。
func (s *fanoutAttemptState) observeFanoutAttemptRecovery(kind uint8) {
	if kind != 2 && kind != 6 {
		return
	}
	if decision := s.events[kind].Recovery(); decision.Emit {
		jobLogger.Info("RedisJob fanout attempt responsibility recovered",
			"source_id", s.profile.layout.source.id,
			"layout_id", s.profile.layout.id,
			"operation", "fanout_attempt",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
}
