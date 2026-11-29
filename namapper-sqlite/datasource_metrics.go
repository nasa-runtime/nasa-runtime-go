package namappersqlite

import (
	"slices"

	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

type nativeDatabaseMetrics struct {
	reader NativeReader
}

// DatasourceMetrics 业务作用：交付原 SQLite 客户端同一静态方法的逻辑调用、实际原生 SQL 尝试及结果流指标。
// 参数说明：
// - config：固定中立目录的全量展开序列和每族标签域预算。
// - recordRows：是否发布该应用确认的原生或流交付行数。
// 返回：实际来源的只读中立读者。观察域失效、统计分桶不一致或容量不足时拒绝，不执行 SQL。
func (c *Client) DatasourceMetrics(config core.MapperMetricsBridgeConfig, recordRows bool) (*core.MapperMetricsBridge, error) {
	if c == nil || c.state == nil || c.state.calls == nil || c.state.streams == nil {
		return nil, ErrInvalid
	}
	state := c.state
	reader, err := c.NativeReader()
	if err != nil {
		return nil, err
	}
	// 只在原生与公共有限桶完全相等时共享累计分布，禁止重分桶推测原始请求延迟。
	if !slices.Equal(sqlite.StatementLatencyBounds(), core.MapperCallLatencyBounds()) {
		return nil, core.ErrMapperMetricsInvalid
	}
	source, err := core.NewMapperMetricsSourceWithDatabaseReader(core.MapperMetricsConfig{
		Catalog: &state.catalog,
		Calls:   &state.calls.reader,
		Streams: &state.streams.reader,
		Limits:  core.MapperMetricsLimits{MaxSeries: core.MaxMapperMetricSeries},
	}, nativeDatabaseMetrics{reader: *reader})
	if err != nil {
		return nil, err
	}
	source, err = source.ForDatasource("sqlite", state.identity.Name, recordRows)
	if err != nil {
		return nil, err
	}
	return source.Neutral(config)
}

// Snapshot 业务作用：从原 SQLite 完成单元复制执行事实并转成统一数据库指标的固定分类。
// 参数说明: 无。
// 返回：按原静态方法顺序的完整事实；SQL 尝试、正常交付和事务结果各由自己的原窗口决定。
func (r nativeDatabaseMetrics) Snapshot() ([]core.MapperDatabaseSnapshot, error) {
	values, err := r.reader.Snapshot()
	if err != nil {
		return nil, err
	}
	result := make([]core.MapperDatabaseSnapshot, len(values))
	for index, value := range values {
		method, err := value.Method.Description()
		if err != nil {
			return nil, err
		}
		statistics := value.Statistics
		rows := statistics.DirectChanges
		if method.Operation == "query" || method.Operation == "stream" {
			rows = statistics.Rows
		}
		fact := core.MapperDatabaseSnapshot{
			Method:                    value.Method,
			Open:                      statistics.Open,
			Rows:                      rows,
			Slow:                      statistics.Slow,
			SlowThresholdMilliseconds: value.SlowThresholdMilliseconds,
			Saturated:                 statistics.Saturated,
		}
		failures := statistics.Completed[sqlite.StatementError-1]
		// 原生错误的结构化约束与通用数据库失败采用 SQLx 共同词表。没有引擎证据的边界拒绝保留为 other。
		constraints := min(failures, statistics.ConstraintViolations)
		uncoded := min(failures-constraints, statistics.ErrorsByPrimaryCode[0])
		fact.Completed[core.MapperDatabaseOK-1] = statistics.Completed[sqlite.StatementOK-1]
		fact.Completed[core.MapperDatabaseConstraint-1] = constraints
		fact.Completed[core.MapperDatabaseError-1] = failures - constraints - uncoded
		fact.Completed[core.MapperDatabaseOther-1] = uncoded
		fact.Completed[core.MapperDatabaseCancelled-1] = statistics.Completed[sqlite.StatementCancelled-1]
		fact.Completed[core.MapperDatabasePanic-1] = statistics.Completed[sqlite.StatementPanic-1]
		for status, duration := range statistics.Durations {
			fact.Durations[status] = core.MapperCallDuration(duration)
		}
		result[index] = fact
	}
	return result, nil
}
