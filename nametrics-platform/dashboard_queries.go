package nametrics_platform

import "fmt"

const (
	dashboardScope    = `deployment_environment=~"$environment",cluster=~"$cluster",service_name=~"$service"`
	dashboardInstance = `,service_instance_id=~"$instance"`
	dashboardSelector = dashboardScope + `,service_version=~"$version"` + dashboardInstance
	dashboardDB       = dashboardSelector + `,driver=~"$driver",datasource=~"$datasource"`
	dashboardSQL      = dashboardDB + `,operation=~"$operation",method=~"$method"`
	dashboardStream   = dashboardDB + `,method=~"$method"`
	dashboardGroup    = "deployment_environment,cluster,service_name,driver,datasource,operation,method"
)

type dashboardQueries struct {
	gate platformQuery
}

// newDashboardQueries 业务作用：为看板统一使用通过原实例身份门禁的查询。
// 参数说明: 无。
// 返回：嵌入固定 PromQL 变量范围的看板查询器。
func newDashboardQueries() dashboardQueries {
	return dashboardQueries{gate: platformQuery{eligible: eligibleInstances(dashboardScope + dashboardInstance)}}
}

// vector 业务作用：读取同范围、身份有效的当前业务值。
// 参数说明：
// - metric：固定业务指标族。
// - labels：面板指定的固定标签选择器。
// 返回：通过原实例门禁的瞬时向量。
func (q dashboardQueries) vector(metric, labels string) string {
	return q.gate.scoped(fmt.Sprintf("%s{%s}", metric, labels))
}

// rates 业务作用：对原累计指标按 Grafana 当前速率窗口求值后筛选有效实例。
// 参数说明：
// - metric：固定累计指标族或分桶名称。
// - labels：该面板固定过滤条件。
// 返回：保持原实例的速率向量。
func (q dashboardQueries) rates(metric, labels string) string {
	return q.gate.scoped(fmt.Sprintf("rate(%s{%s}[$__rate_interval])", metric, labels))
}

// rate 业务作用：合并有权实例的累计业务速率，保留源操作维度。
// 参数说明：
// - metric：固定业务指标族。
// - labels：用于当前面板的固定过滤条件。
// 返回：按环境、集群、服务和操作维度求和的速率表达式。
func (q dashboardQueries) rate(metric, labels string) string {
	return fmt.Sprintf("sum by (%s) (%s)", dashboardGroup, q.rates(metric, labels))
}

// histogram 业务作用：在原实例门禁之后聚合真实分桶并生成指定分位。
// 参数说明：
// - metric：固定直方图原名。
// - labels：面板用于选择同口径样本的标签条件。
// - quantile：面板已定义的分位值。
// 返回：保留部署和数据库方法维度的分位查询。
func (q dashboardQueries) histogram(metric, labels string, quantile float64) string {
	return fmt.Sprintf("histogram_quantile(%s, sum by (le,deployment_environment,cluster,service_name,driver,datasource,method) (%s))",
		number(quantile), q.rates(metric+"_bucket", labels))
}

// mapperPanels 业务作用：定义 Mapper 调用、数据库、缓存与流行为的固定部署面板。
// 参数说明: 无。
// 返回：按业务阅读顺序渲染的指标查询，缺失值保持空向量。
func (q dashboardQueries) mapperPanels() []dashboardPanel {
	methodCalls := q.rate("namapper_method_calls_total", dashboardSQL)
	databaseCalls := q.rate("namapper_db_client_operations_total", dashboardSQL)
	success := dashboardSQL + `,status="success"`
	return []dashboardPanel{
		{
			title: "Mapper 完成速率",
			query: methodCalls,
		},
		{
			title: "Mapper 失败率",
			query: fmt.Sprintf("%s / clamp_min(%s, 1e-12)", q.rate("namapper_method_calls_total", dashboardSQL+`,outcome=~"error|panic"`), methodCalls),
		},
		{
			title: "Mapper 取消率",
			query: fmt.Sprintf("%s / clamp_min(%s, 1e-12)", q.rate("namapper_method_calls_total", dashboardSQL+`,outcome="cancelled"`), methodCalls),
		},
		{
			title: "Mapper 成功调用 P99",
			query: q.histogram("namapper_method_duration_seconds", success, 0.99),
		},
		{
			title: "Mapper 在途调用",
			query: fmt.Sprintf("sum by (method) (%s)", q.vector("namapper_method_in_flight", dashboardSQL)),
		},
		{
			title: "数据库调用速率",
			query: databaseCalls,
		},
		{
			title: "数据库失败率",
			query: fmt.Sprintf("%s / clamp_min(%s, 1e-12)", q.rate("namapper_db_client_operations_total", dashboardSQL+`,outcome!~"ok|not_found|cancelled"`), databaseCalls),
		},
		{
			title: "成功调用 P50",
			query: q.histogram("namapper_db_client_duration_seconds", success, 0.5),
		},
		{
			title: "成功调用 P95",
			query: q.histogram("namapper_db_client_duration_seconds", success, 0.95),
		},
		{
			title: "成功调用 P99",
			query: q.histogram("namapper_db_client_duration_seconds", success, 0.99),
		},
		{
			title: "缓存与数据库路径",
			query: fmt.Sprintf("sum by (path) (%s)", q.rates("namapper_method_calls_total", dashboardSQL)),
		},
		{
			title: "数据库在途调用",
			query: fmt.Sprintf("sum by (method) (%s)", q.vector("namapper_db_client_in_flight", dashboardSQL)),
		},
		{
			title: "慢操作速率",
			query: q.rate("namapper_slow_operations_total", dashboardSQL),
		},
		{
			title: "返回与影响行数",
			query: fmt.Sprintf("sum by (kind,method) (%s)", q.rates("namapper_rows_total", dashboardSQL)),
		},
		{
			title: "Stream 首行 P99",
			query: q.histogram("namapper_stream_time_to_first_row_seconds", dashboardStream, 0.99),
		},
		{
			title: "Stream 生命周期 P99",
			query: q.histogram("namapper_stream_lifetime_seconds", dashboardStream, 0.99),
		},
		{
			title: "Stream 打开数量",
			query: fmt.Sprintf("sum by (method) (%s)", q.vector("namapper_stream_open", dashboardStream)),
		},
		{
			title: "Stream 终态",
			query: fmt.Sprintf("sum by (method,outcome) (%s)", q.rates("namapper_streams_total", dashboardStream)),
		},
		{
			title: "实例调用 Top K",
			query: fmt.Sprintf("topk(10,sum by (service_instance_id) (%s))", q.rates("namapper_db_client_operations_total", dashboardSQL)),
		},
	}
}

// datasourcePanels 业务作用：定义真实连接池、获取等待和事务槽的部署观察面板。
// 参数说明: 无。
// 返回：保留最大局部利用率与整个服务聚合量的查询组。
func (q dashboardQueries) datasourcePanels() []dashboardPanel {
	pool := q.vector("natx_pool_connections", dashboardDB+`,state="in_use"`)
	capacity := q.vector("natx_pool_max_connections", dashboardDB)
	success := dashboardDB + `,status="success"`
	return []dashboardPanel{
		{
			title: "连接池近似连接数",
			query: fmt.Sprintf("sum by (driver,datasource,state) (%s)", q.vector("natx_pool_connections", dashboardDB)),
		},
		{
			title: "连接池容量",
			query: fmt.Sprintf("sum by (driver,datasource) (%s)", capacity),
		},
		{
			title: "集群连接池使用率",
			query: fmt.Sprintf("sum by (driver,datasource) (%s) / clamp_min(sum by (driver,datasource) (%s),1)", pool, capacity),
		},
		{
			title: "单实例最高使用率",
			query: fmt.Sprintf("max by (driver,datasource) (%s / ignoring(state) clamp_min(%s,1))", pool, capacity),
		},
		{
			title: "成功获取连接 P99",
			query: q.histogram("natx_connection_acquire_duration_seconds", success, 0.99),
		},
		{
			title: "连接获取超时",
			query: q.rate("natx_connection_acquires_total", dashboardDB+`,outcome="timeout"`),
		},
		{
			title: "连接获取在途",
			query: fmt.Sprintf("sum by (datasource,purpose) (%s)", q.vector("natx_connection_acquire_in_flight", dashboardDB)),
		},
		{
			title: "事务连接槽等待 P99",
			query: q.histogram("natx_transaction_slot_wait_duration_seconds", success, 0.99),
		},
		{
			title: "事务连接槽等待并发",
			query: fmt.Sprintf("sum by (datasource) (%s)", q.vector("natx_transaction_slot_wait_in_flight", dashboardDB)),
		},
		{
			title: "事务连接槽取消",
			query: q.rate("natx_transaction_slot_waits_total", dashboardDB+`,outcome="cancelled"`),
		},
	}
}

// notificationPanels 业务作用：用 provider 原接受语义观察投递、排队、失败和拥塞。
// 参数说明: 无。
// 返回：给出队列、终态与投递耗时的固定查询组。
func (q dashboardQueries) notificationPanels() []dashboardPanel {
	depth := q.vector("nanotify_queue_depth", dashboardSelector)
	capacity := q.vector("nanotify_queue_capacity", dashboardSelector)
	result := q.rates("nanotify_deliveries_total", dashboardSelector)
	return []dashboardPanel{
		{
			title: "通知入队速率",
			query: fmt.Sprintf("sum by (provider,event) (%s)", q.rates("nanotify_enqueued_total", dashboardSelector)),
		},
		{
			title: "通知丢弃原因",
			query: fmt.Sprintf("sum by (provider,event,reason) (%s)", q.rates("nanotify_dropped_total", dashboardSelector)),
		},
		{
			title: "通知队列深度",
			query: depth,
		},
		{
			title: "通知队列容量",
			query: capacity,
		},
		{
			title: "最拥塞实例队列",
			query: fmt.Sprintf("max(%s / clamp_min(%s,1))", depth, capacity),
		},
		{
			title: "Provider 投递结果",
			query: fmt.Sprintf("sum by (provider,outcome) (%s)", result),
		},
		{
			title: "Provider 成功率",
			query: fmt.Sprintf("sum by (provider) (%s) / clamp_min(sum by (provider) (%s),1e-12)", q.rates("nanotify_deliveries_total", dashboardSelector+`,outcome="accepted"`), result),
		},
		{
			title: "Provider 投递耗时 P99",
			query: fmt.Sprintf("histogram_quantile(0.99, sum by (le,provider) (%s))", q.rates("nanotify_delivery_duration_seconds_bucket", dashboardSelector)),
		},
	}
}

// interfacePanels 业务作用：展示进程库存、平台抓取可用性、远端心跳与接口实际调用速率。
// 参数说明: 无。
// 返回：便于按原部署实例核对采集链路及业务流量的查询组。
func (q dashboardQueries) interfacePanels() []dashboardPanel {
	return []dashboardPanel{
		{
			title: "实例库存与部署版本",
			query: "napp_instance_info{" + dashboardSelector + "}",
		},
		{
			title: "抓取目标可用性",
			query: "up{" + dashboardScope + "}",
		},
		{
			title: "远程指标心跳年龄",
			query: "time() - napp_observability_heartbeat_unixtime_seconds{" + dashboardSelector + "}",
		},
		{
			title: "接口调用速率",
			query: fmt.Sprintf("sum by (command,group) (%s)", q.rates("nafana_requests_total", dashboardSelector)),
		},
	}
}
