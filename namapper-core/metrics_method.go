package namapper_core

// appendMapperMethodMetrics 业务作用：按原方法的执行类别合并固定观察域，保留流部分交付与排除消费者的活跃时间。
// 参数说明：
// - samples：本轮完整静态目录的有限样本列表。
// - method：原目录的方法描述，只用于固定标签，不输出SQL模板。
// - calls：原方法逻辑调用事实。
// - database：原方法真实数据库尝试事实。
// - streams：原方法独立流事实，非stream方法不会导出流指标。
// - recordRows：本固定出口是否发布原已确认行数。
// 返回：追加后的列表；保留各域真实发布顺序差异，不把它们拼成全局原子快照。
func appendMapperMethodMetrics(samples []MapperMetricSample, method MapperMethodConfig, calls MapperCallSnapshot, database MapperDatabaseSnapshot, streams MapperStreamSnapshot, recordRows bool) []MapperMetricSample {
	base := []MapperMetricLabel{
		{
			Name:  "method",
			Value: method.Method,
		},
		{
			Name:  "driver",
			Value: method.Driver,
		},
		{
			Name:  "datasource",
			Value: method.Datasource,
		},
		{
			Name:  "operation",
			Value: method.Operation,
		},
	}
	streamBase := base[:3]
	for path := MapperCallCache; path <= MapperCallPreExecution; path++ {
		for outcome := MapperCallOK; outcome <= MapperCallPanic; outcome++ {
			samples = appendMapperMetric(samples, "namapper_method_calls_total", MapperMetricCounter, base, calls.Completed[path-1][outcome-1], calls.Saturated,
				MapperMetricLabel{
					Name:  "path",
					Value: path.String(),
				},
				MapperMetricLabel{
					Name:  "outcome",
					Value: outcome.String(),
				},
			)
		}
	}
	statuses := [...]string{
		"success",
		"failure",
		"cancelled",
	}
	for i, status := range statuses {
		label := MapperMetricLabel{
			Name:  "status",
			Value: status,
		}
		samples = appendMapperHistogram(samples, "namapper_method_duration_seconds", base, calls.Durations[i], mapperCallLatencyBounds[:], label)
		duration := database.Durations[i]
		if method.Operation == "stream" {
			// 同步消费者不是数据库活跃等待，统一指标使用真实Active，不修改原Database占用快照。
			duration = streams.Active[i]
		}
		samples = appendMapperHistogram(samples, "namapper_db_client_duration_seconds", base, duration, mapperCallLatencyBounds[:], label)
	}
	for outcome := MapperDatabaseOK; outcome <= MapperDatabaseOther; outcome++ {
		samples = appendMapperMetric(samples, "namapper_db_client_operations_total", MapperMetricCounter, base, database.Completed[outcome-1], database.Saturated, MapperMetricLabel{
			Name:  "outcome",
			Value: outcome.String(),
		})
	}
	samples = appendMapperMetric(samples, "namapper_method_in_flight", MapperMetricGauge, base, calls.Open, calls.Saturated)
	samples = appendMapperMetric(samples, "namapper_db_client_in_flight", MapperMetricGauge, base, database.Open, database.Saturated)
	rows, slow, saturated := database.Rows, database.Slow, database.Saturated
	rowKind := "affected"
	if method.Operation == "query" || method.Operation == "stream" {
		rowKind = "returned"
	}
	if method.Operation == "stream" {
		// 流已交付的部分行不能因后续失败消失，慢量也必须沿排除消费者的同一Active范围。
		rows, slow, saturated = streams.Rows, streams.Slow, streams.Saturated
	}
	if recordRows {
		samples = appendMapperMetric(samples, "namapper_rows_total", MapperMetricCounter, base, rows, saturated, MapperMetricLabel{
			Name:  "kind",
			Value: rowKind,
		})
	}
	samples = appendMapperMetric(samples, "namapper_slow_operations_total", MapperMetricCounter, base, slow, saturated)
	if method.Operation != "stream" {
		return samples
	}
	return appendMapperStreamMetrics(samples, streamBase, streams)
}

// appendMapperStreamMetrics 业务作用：共同投影原流终态、首行及实际活跃和消费时间，不重新计算已发布的流事实。
// 参数说明：
// - samples：本轮已核定容量的样本列表。
// - streamBase：原方法、driver及datasource三个固定标签。
// - streams：原独立流观察快照。
// 返回：追加十六个流样本，生命周期与活跃时长保留各自固定分桶。
func appendMapperStreamMetrics(samples []MapperMetricSample, streamBase []MapperMetricLabel, streams MapperStreamSnapshot) []MapperMetricSample {
	for outcome := MapperStreamCompleted; outcome <= MapperStreamPanic; outcome++ {
		samples = appendMapperMetric(samples, "namapper_streams_total", MapperMetricCounter, streamBase, streams.Completed[outcome-1], streams.Saturated, MapperMetricLabel{
			Name:  "outcome",
			Value: outcome.String(),
		})
	}
	for i, status := range [...]string{"success", "failure", "cancelled"} {
		label := MapperMetricLabel{
			Name:  "status",
			Value: status,
		}
		samples = appendMapperHistogram(samples, "namapper_stream_lifetime_seconds", streamBase, streams.Lifetimes[i], mapperStreamLifetimeBounds[:], label)
		samples = appendMapperHistogram(samples, "namapper_stream_active_duration_seconds", streamBase, streams.Active[i], mapperCallLatencyBounds[:], label)
		samples = appendMapperHistogram(samples, "namapper_stream_consumer_duration_seconds", streamBase, streams.Consumers[i], mapperCallLatencyBounds[:], label)
	}
	samples = appendMapperHistogram(samples, "namapper_stream_time_to_first_row_seconds", streamBase, streams.TimeToFirstRow, mapperCallLatencyBounds[:])
	return appendMapperMetric(samples, "namapper_stream_open", MapperMetricGauge, streamBase, streams.Open, streams.Saturated)
}
