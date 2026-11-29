package job

import (
	"context"
	"log/slog"

	"nasa/natelemetry"
)

// observeManualFire 业务作用：记录手工创建或采用事实，并在有上游链路时关联已确认的运行身份。
// 参数说明：
// - ctx：手工调用的原链路范围，仅提取有效追踪标识。
// - result：完整回执，未知时必须为零值。
// - err：固定业务结局，不输出底层错误正文。
// 返回：固定来源限频与回执恢复；INFO不表示Handler已开始，采用不证明索引完整，未知不被解释为未写入。
func (s *runtimeProfileState) observeManualFire(ctx context.Context, result ManualFireResult, err error) {
	if err != nil {
		if err == ErrLayoutContext {
			return
		}
		index, reason, level := 0, "unknown", slog.LevelError
		if err == ErrManualFireRejected {
			index = int(result.Code) - 2
			switch result.Code {
			case ManualFireNotFound:
				reason, level = "not_found", slog.LevelWarn
			case ManualFireStateMismatch:
				reason, level = "admission", slog.LevelWarn
			case ManualFireSourceMismatch:
				reason = "source_mismatch"
			case ManualFireDefinitionMismatch:
				reason = "definition_mismatch"
			case ManualFireStorageMismatch:
				reason = "storage_mismatch"
			case ManualFireClockMismatch:
				reason = "clock_contract"
			}
		}
		if decision := s.manualFire[index].Failure(); decision.Emit {
			jobLogger.Log(
				context.Background(), level, "RedisJob manual fire refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "manual_fire",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for index := range s.manualFire {
		if decision := s.manualFire[index].Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob manual fire receipt recovered",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "manual_fire",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
	code, _ := result.Code.WireName()
	fields := []slog.Attr{
		slog.Uint64("source_id", s.layout.source.id),
		slog.Uint64("layout_id", s.layout.id),
		slog.String("operation", "manual_fire"),
		slog.String("outcome", code),
	}
	if trace, ok := natelemetry.FromContext(ctx); ok && (result.Code == ManualFireCreated || result.Code == ManualFireAdopted) {
		// 用已确认的派生运行身份关联链路，原始请求标识与头不进入持久合同或日志。
		fields = append(fields,
			slog.String("trace_id", trace.TraceIDHex()),
			slog.String("run_id", result.RunID),
		)
	}
	jobLogger.LogAttrs(context.Background(), slog.LevelInfo, "RedisJob manual fire receipt confirmed", fields...)
}
