package namapper_pgsql

import (
	"context"
	"log/slog"

	core "nasa/namapper-core"
)

// observeDatabaseLogs 业务作用：在原来源责任内裁决实际驱动或映射错误与慢事件的唯一出口，保持保护诊断独立。
// 参数说明：
// - ctx：原执行预算及任务元数据，不转移日志责任。
// - kind：本包固定的query、stream或command。
// - category：实际阶段，只有驱动和映射错误由可配置错误政策处理，其它保护诊断保留原规则。
// - database：与累计使用同一结束时刻的本次数据库报告。
// - stream：流的本次原方法Active及消费者报告，不得使用其它调用的累计差值。
// - databaseCode：原分类已确认的名义pq或pgx结构化SQLState，未再次遍历错误对象。
// 返回：true表示错误事件已由政策处理，停用时也不重复阶段ERROR；许可、日志或慢事件结束前仍持有原来源。
func (s *clientState) observeDatabaseLogs(ctx context.Context, kind string, category int, database core.MapperDatabaseReport, stream *core.MapperStreamReport, databaseCode string) bool {
	if !database.Observed {
		return false
	}
	if category == 2 || category == 3 {
		duration, slow := database.Duration, database.Slow
		if kind == "stream" {
			// 没有本次流证据时不能把消费者耗时当数据库活跃时间，交原阶段诊断处理失败。
			if stream == nil || !stream.Observed || stream.Method != database.Method {
				return false
			}
			duration, slow = stream.Active, stream.Slow
		}
		decision, err := s.errorLog.Decide(database.Method, database.Outcome, databaseCode)
		if err == nil && decision.ExecutionError {
			if decision.Emit {
				slot, _ := database.Method.Slot()
				attributes := []slog.Attr{
					slog.String("operation", kind+"_failed"),
					slog.String("event", "execution_error"),
					slog.Uint64("source_generation", s.identity.Generation),
					slog.Int("method_slot", slot),
					slog.Int("category", category),
					slog.String("outcome", database.Outcome.String()),
					slog.Uint64("duration_ns", uint64(duration)),
					slog.Uint64("rows", database.Rows),
					slog.Bool("slow", slow),
					slog.Uint64("suppressed", decision.Suppressed),
					slog.Uint64("sequence", decision.Sequence),
				}
				if kind == "stream" {
					attributes = append(attributes,
						slog.String("stream_outcome", stream.Outcome.String()),
						slog.Uint64("consumer_ns", uint64(stream.Consumer)),
						slog.Uint64("lifetime_ns", uint64(stream.Lifetime)),
					)
				}
				if decision.SQLTemplate != "" {
					attributes = append(attributes, slog.String("sql", decision.SQLTemplate))
				}
				if decision.DatabaseCode != "" {
					attributes = append(attributes, slog.String("database_code", decision.DatabaseCode))
				}
				queryLogger.LogAttrs(ctx, decision.Level, "PostgreSQL Mapper "+kind+" failed", attributes...)
			}
			if !decision.Selected {
				// 只有明确停用错误事件才继续选择慢事件，冷却抑制不能绕过错误优先级。
				s.observeSlow(ctx, kind, database, stream)
			}
			return true
		}
	}
	// 关闭或容量等保护失败仍有独立固定诊断，不能另外申请慢许可或用配置撤掉保护事件。
	if database.Outcome == core.MapperDatabaseOK || database.Outcome == core.MapperDatabaseNotFound || database.Outcome == core.MapperDatabaseCancelled {
		s.observeSlow(ctx, kind, database, stream)
	}
	return false
}
