package namapper_pgsql

import (
	"context"
	"log/slog"

	core "nasa/namapper-core"
)

// observeSlow 业务作用：在原来源仍持有调用责任时处理唯一慢事件，使用与指标相同的完成事实且不输出运行期材料。
// 参数说明：
// - ctx：原SQL执行及任务元数据，不刷新预算或异步转移日志责任。
// - kind：固定query、command或stream。
// - database：实际数据库完成报告，入口未执行或真实执行错误不发放慢日志许可。
// - stream：只对stream提供本次局部报告，活跃时间排除同步消费者和其defer。
// 返回：无；真实执行错误优先已有错误事件，正常未命中和取消仍可按阈值输出，冷却许可先于锁外日志。
func (s *clientState) observeSlow(ctx context.Context, kind string, database core.MapperDatabaseReport, stream *core.MapperStreamReport) {
	// 执行错误已经由原控制域保存且交给错误事件，不能再消耗慢许可或重复输出同次失败。
	if !database.Observed || database.Outcome != core.MapperDatabaseOK && database.Outcome != core.MapperDatabaseNotFound && database.Outcome != core.MapperDatabaseCancelled {
		return
	}
	method, duration, slow := database.Method, database.Duration, database.Slow
	if kind == "stream" {
		// 缺少本次原方法报告时没有排除消费者的证据，不能用包含消费者的数据库时长代替。
		if stream == nil || !stream.Observed || stream.Method != method {
			return
		}
		duration, slow = stream.Active, stream.Slow
	}
	if !slow {
		return
	}
	decision, err := s.slowLog.Decide(method, duration)
	if err != nil || !decision.Emit {
		return
	}
	slot, _ := method.Slot()
	attributes := []slog.Attr{
		slog.String("operation", kind+"_slow"),
		slog.Uint64("source_generation", s.identity.Generation),
		slog.Int("method_slot", slot),
		slog.String("outcome", database.Outcome.String()),
		slog.Uint64("duration_ns", uint64(duration)),
		slog.Uint64("slow_threshold_ms", decision.ThresholdMilliseconds),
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
	queryLogger.LogAttrs(ctx, decision.Level, "PostgreSQL Mapper "+kind+" slow", attributes...)
}
