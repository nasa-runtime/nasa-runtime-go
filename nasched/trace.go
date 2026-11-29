package nasched

import (
	"context"
	"strconv"
	"time"
	"unicode/utf8"

	"nasa/natelemetry"
)

// runTracedTask 业务作用：为已取得实际执行资格的调度正文建立独立根，并把关联身份交给业务出站操作。
// 参数说明：
// - ctx：Runner 交付给本次任务的实际取消范围。
// - task：复用已冻结名称与业务函数的原任务。
// - scheduledAt：本次计划触发时刻，保留排队前的原时间。
// 返回：原业务结局。跨度只在正文真实结束或异常退出时完成，观测配置失效时仍运行任务。
func (s *Scheduler) runTracedTask(ctx context.Context, task *managedTask, scheduledAt time.Time) error {
	recorder := s.options.SpanRecorder
	if recorder != (natelemetry.SpanRecorder{}) {
		span, err := recorder.StartRoot(scheduledSpanOptions(task.stats.Name, scheduledAt))
		if err == nil {
			defer span.Finish(0)
			ctx = natelemetry.WithSpanRecorder(ctx, recorder)
			return task.runWithBudget(natelemetry.WithTraceContext(ctx, span.Context()))
		}
	}
	return task.runWithBudget(natelemetry.WithTraceContext(ctx, natelemetry.NewRoot(false)))
}

// scheduledSpanOptions 业务作用：保留排队前的计划身份，并把已存在的长任务名称限制在导出合同内。
// 参数说明：
// - name：应用明确登记的原任务名称。
// - scheduledAt：计划触发时刻。
// 返回：有界内部跨度声明。名称无法导出时保留统一跨度名称及原调度时刻。
func scheduledSpanOptions(name string, scheduledAt time.Time) natelemetry.SpanOptions {
	const prefix = "scheduled "
	options := natelemetry.SpanOptions{
		Name: prefix + "task",
		Kind: natelemetry.SpanInternal,
		Attributes: []natelemetry.SpanAttribute{
			{
				Key:   "scheduler.scheduled_at_ms",
				Value: strconv.FormatInt(scheduledAt.UnixMilli(), 10),
			},
		},
	}
	if len(name) <= natelemetry.MaxSpanNameBytes-len(prefix) && utf8.ValidString(name) {
		options.Name = prefix + name
		options.Attributes = append(options.Attributes, natelemetry.SpanAttribute{
			Key:   "scheduler.task.name",
			Value: name,
		})
	}
	return options
}
