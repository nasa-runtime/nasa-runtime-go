package namapper_pgsql

import (
	"context"

	core "nasa/namapper-core"
)

// observeBoundDatabase 业务作用：保留真实数据库与流的独占终态报告，在原来源责任内先完成通知再交付日志事实。
// 参数说明：
// - ctx：实际SQL范围的原预算，取池已完成，不重新设置期限。
// - binding：本包已冻结的方法、原client及本次局部流报告，不接收动态路由或任意完成回调。
// - action：实际驱动、映射及资源关闭正文，分类前已经由原控制域保存失败保护。
// 返回：原值、同一累计时刻报告及原原因；panic与Goexit展开中也先尝试有界通知，不在此执行日志、渠道或释放原来源责任。
func observeBoundDatabase[T any](ctx context.Context, binding boundCall[T], action func(context.Context) (T, core.MapperDatabaseCompletion, error)) (value T, report core.MapperDatabaseReport, err error) {
	defer func() {
		binding.client.observeDatabaseAlerts(binding.kind, report, binding.streamReport)
	}()
	value, err = core.ObserveMapperDatabaseIntoReport(ctx, binding.client.database, binding.method, &report, action)
	return value, report, err
}

// observeDatabaseAlerts 业务作用：将同次真实执行终态交给冻结通知政策，独立于日志开关和数据库返回值。
// 参数说明：
// - kind：本包固定的query、command或stream。
// - database：实际驱动及关闭退出后发布的原单次报告，异常展开也须有真实观察资格。
// - stream：本次独占流报告，只有同原方法的Active可作为流数据库耗时。
// 返回：无；入口拒绝不通知，队列满、停止、未安装default及冷却仅保留通知计数，不改变原SQL或异常。
func (s *clientState) observeDatabaseAlerts(kind string, database core.MapperDatabaseReport, stream *core.MapperStreamReport) {
	if s.alerts == nil || !database.Observed {
		return
	}
	duration := database.Duration
	if kind == "stream" {
		// 没有同次流完成证据就不能把消费者或其它方法的时间解释为数据库活跃时长。
		if stream == nil || !stream.Observed || stream.Method != database.Method {
			return
		}
		duration = stream.Active
	}
	_, _ = s.alerts.TryNotify(database.Method, database.Outcome, duration)
}

// Alerts 业务作用：读取实际绑定的原方法通知窗口，不把队列许可和入队解释为渠道送达。
// 参数说明: 无。
// 返回：已配置时返回原政策独立快照及true；未配置返回nil及false，零值client拒绝；显式共享政策的client共享冷却和累计。
func (c *Client) Alerts() ([]core.MapperAlertSnapshot, bool, error) {
	if c == nil || c.state == nil {
		return nil, false, ErrInvalid
	}
	if c.state.alerts == nil {
		return nil, false, nil
	}
	facts, err := c.state.alerts.Snapshot()
	return facts, true, err
}
