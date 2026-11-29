package napp

import (
	"context"

	mysql "nasa/namapper"
	core "nasa/namapper-core"
	pgsql "nasa/namapper-pgsql"
	metrics "nasa/nametrics-core"
	"nasa/natx"
)

const sqlMapperMetricsResource = "sql_mapper_metrics"

// SQLMapperMetricClient 是 MySQL 和 PostgreSQL Mapper 的固定只读观测接口。
type SQLMapperMetricClient interface {
	// SourceIdentity 业务作用：提供客户端实际绑定的数据源事实，供应用登记时核对原代次。
	// 参数说明: 无。
	// 返回：实际来源身份，无效客户端返回零值。
	SourceIdentity() natx.SourceIdentity
	// DatasourceMetrics 业务作用：构造对本客户端原方法的中立只读指标源。
	// 参数说明：
	// - config：目录及其固定标签域预算。
	// - recordRows：本应用是否发布确认行数。
	// 返回：原方法的固定采集读者或目录错误，不执行 SQL。
	DatasourceMetrics(config core.MapperMetricsBridgeConfig, recordRows bool) (*core.MapperMetricsBridge, error)
}

type applicationSQLMapperMetrics struct {
	gate    *Gate
	owner   *resourceOwner
	clients []SQLMapperMetricClient
}

// ProvideSQLMapperMetrics 业务作用：在 Mapper 组件准备期登记实际原客户端，供同应用 SQL 指标出口借用。
// 参数说明：
// - ctx：准备、原数据源校验和登记期限。
// - scope：Mapper 组件的原准备作用域，必须能直接借用每个客户端所绑定的数据源。
// - clients：已创建的原生 MySQL 或 PostgreSQL Mapper 客户端，最多 64 个。
// 返回：登记成功时交付只读观测权。外来代次、未知实现、登记关闭或重复声明时拒绝，不执行 SQL 或取得关闭权。
func ProvideSQLMapperMetrics(ctx context.Context, scope *Scope, clients ...SQLMapperMetricClient) error {
	if ctx == nil || !validResourceScope(scope) || len(clients) == 0 || len(clients) > maxSQLMetricSources {
		return ErrSQLMetricsBinding
	}
	frozen := make([]SQLMapperMetricClient, 0, len(clients))
	for _, supplied := range clients {
		// 只认原生客户端的固定身份，业务接口实现不能用回调授予来自另一应用的数据源资格。
		switch client := supplied.(type) {
		case *mysql.Client:
			if client == nil {
				return ErrSQLMetricsBinding
			}
			copy := *client
			frozen = append(frozen, &copy)
		case *pgsql.Client:
			if client == nil {
				return ErrSQLMetricsBinding
			}
			copy := *client
			frozen = append(frozen, &copy)
		default:
			return ErrSQLMetricsBinding
		}
	}
	prepared := sqlNotificationPrepareScope{
		scope:     scope,
		gate:      scope.gate,
		owner:     scope.owner,
		directory: scope.directory,
		name:      scope.name,
	}
	if err := prepared.validate(); err != nil {
		return err
	}
	for _, client := range frozen {
		identity := client.SourceIdentity()
		if identity.Generation == 0 {
			return ErrSQLMetricsBinding
		}
		handle, err := Lookup[SQLTransactions](scope, identity.Name, SQLTransactionsResource)
		if err != nil {
			return err
		}
		source, _, err := readSQLMetricSource(ctx, prepared, identity.Name, handle)
		if err != nil {
			return err
		}
		// 同名资源换代会改变真实来源身份，只有复验通过的原绑定可以向当前应用公开指标。
		if source.Identity() != identity {
			return ErrSQLMetricsBinding
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := prepared.validate(); err != nil {
		return err
	}
	return Provide(scope, sqlMapperMetricsResource, applicationSQLMapperMetrics{
		gate:    scope.gate,
		owner:   scope.owner,
		clients: frozen,
	})
}

// mapperMetricRows 业务作用：读取应用出口原配置代的 SQL 行数政策，同一次启动中所有 Mapper 共享该设置。
// 参数说明：
// - ctx：配置读取及校验期限。
// - snapshot：出口组件构造时冻结的原配置代。
// 返回：是否发布确认行数，缺省为 true。非法对象、未知字段或非布尔值拒绝启动。
func mapperMetricRows(ctx context.Context, snapshot *ConfigSnapshot) (bool, error) {
	if ctx == nil || snapshot == nil || snapshot.resolution == nil {
		return false, ErrSQLMetricsBinding
	}
	value, found, err := snapshot.resolution.Lookup(metricsBorrowContext{Context: ctx}, "sql")
	if err != nil {
		return false, restoreMetricsFailure(err)
	}
	if !found {
		return true, nil
	}
	for _, key := range []string{"observability", "metrics"} {
		object, ok := value.(map[string]any)
		if !ok {
			return false, ErrSQLMetricsBinding
		}
		value, found = object[key]
		if !found {
			return true, nil
		}
	}
	settings, ok := value.(map[string]any)
	if !ok || len(settings) > 1 {
		return false, ErrSQLMetricsBinding
	}
	if len(settings) == 0 {
		return true, nil
	}
	enabled, ok := settings["record_rows"].(bool)
	if !ok {
		return false, ErrSQLMetricsBinding
	}
	return enabled, nil
}

// sqlMapperReaders 业务作用：借入本应用声明的全部 Mapper 读者，并对同代行数政策和固定指标容量做完整校验。
// 参数说明：
// - ctx：原资源借用和目录冻结期限。
// - scope：出口组件的原准备作用域。
// - limits：所有 SQL 源共用的固定目录及标签域预算。
// 返回：原方法的中立读者；陌生组件、失权、超限或任何构造错误整体拒绝。
func (o *metricsExporterOwner) sqlMapperReaders(ctx context.Context, scope *Scope, limits metrics.GroupLimits) ([]metrics.Reader, error) {
	if len(o.options.SQLMapperOwners) == 0 {
		return nil, nil
	}
	recordRows, err := mapperMetricRows(ctx, o.options.Config)
	if err != nil {
		return nil, err
	}
	config := core.MapperMetricsBridgeConfig{
		CatalogLimits: limits.CatalogLimits,
		DomainLimits:  limits.DomainLimits,
	}
	var readers []metrics.Reader
	for _, name := range o.options.SQLMapperOwners {
		handle, err := Lookup[applicationSQLMapperMetrics](scope, name, sqlMapperMetricsResource)
		if err != nil {
			return nil, err
		}
		err = handle.Use(ctx, func(value applicationSQLMapperMetrics) error {
			if value.gate != scope.gate || value.owner != handle.owner {
				return ErrSQLMetricsBinding
			}
			if len(value.clients) > maxSQLMetricSources-len(readers) {
				return metrics.ErrCapacity
			}
			// 只用原受检客户端构造只读观察，退出借用后沿原依赖图保留资源生命周期。
			for _, client := range value.clients {
				reader, err := client.DatasourceMetrics(config, recordRows)
				if err != nil {
					return err
				}
				readers = append(readers, reader)
			}
			return ctx.Err()
		})
		if err != nil {
			return nil, err
		}
	}
	return readers, nil
}
