package napp

import (
	"context"
	"errors"

	metrics "nasa/nametrics-core"
	"nasa/natx"
	sqlite "nasa/natx-sqlite"
)

const maxSQLMetricSources = 64

var ErrSQLMetricsBinding = errors.New("napp: invalid SQL metrics source binding")

// prepareSQLMetrics 业务作用：把原命名 SQL 池、取用统计和 Mapper 方法组合成同一固定应用读者。
// 参数说明：
// - ctx：借用原来源及登记读者的准备预算。
// - scope：已声明每个来源为直接依赖的原应用作用域。
// - concurrency：两个出口共同接受的实际采集容量。
// 返回：真实 SQL 只读观测目录就绪后成功。越权、陌生来源或容量冲突时拒绝，不发送 SQL。
func (o *metricsExporterOwner) prepareSQLMetrics(ctx context.Context, scope *Scope, concurrency int) error {
	if len(o.options.SQLSourceOwners) == 0 && len(o.options.SQLMapperOwners) == 0 {
		return nil
	}
	scope.mu.Lock()
	prepared := sqlNotificationPrepareScope{
		scope:     scope,
		gate:      scope.gate,
		owner:     scope.owner,
		directory: scope.directory,
		name:      scope.name,
	}
	scope.mu.Unlock()
	if err := prepared.validate(); err != nil {
		return err
	}
	limits := o.options.HTTP.GroupLimits
	readers, err := o.sqlConnectionReaders(ctx, prepared, limits)
	if err != nil {
		return err
	}
	mapperReaders, err := o.sqlMapperReaders(ctx, scope, limits)
	if err != nil {
		return err
	}
	readers = append(readers, mapperReaders...)
	reader, err := metrics.NewCollector(metrics.CollectorConfig{
		Readers:       readers,
		GroupLimits:   limits,
		MaxConcurrent: concurrency,
	})
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := prepared.validate(); err != nil {
		// 借用终态与采集目录构造完成后复验同一准备权限，已保护的应用不能迟到发布资源。
		return err
	}
	if err := Provide[metrics.Reader](scope, MetricsSQLResource, reader); err != nil {
		return err
	}
	o.sqlMetrics = reader
	return nil
}

// sqlConnectionReaders 业务作用：冻结原连接池和等待观察域，仅为声明的受管命名来源构造读者。
// 参数说明：
// - ctx：原资源借用和目录准备期限。
// - prepared：没有封口且已核对依赖的原出口作用域。
// - limits：所有 SQL 读者的固定目录及每族标签域预算。
// 返回：实际池、获取、事务槽与拒绝读者，来源未声明时为空。无 I/O，目录或授权错误整体拒绝。
func (o *metricsExporterOwner) sqlConnectionReaders(ctx context.Context, prepared sqlNotificationPrepareScope, limits metrics.GroupLimits) ([]metrics.Reader, error) {
	if len(o.options.SQLSourceOwners) == 0 {
		return nil, nil
	}
	scope := prepared.scope
	pools := natx.ConnectionPoolMetricsConfig{
		CatalogLimits: limits.CatalogLimits,
		DomainLimits:  limits.DomainLimits,
	}
	waits := natx.ConnectionWaitMetricsConfig{
		CatalogLimits: limits.CatalogLimits,
		DomainLimits:  limits.DomainLimits,
	}
	var sqliteOwners []string
	for _, name := range o.options.SQLSourceOwners {
		handle, err := Lookup[SQLTransactions](scope, name, SQLTransactionsResource)
		if errors.Is(err, ErrResourceMissing) {
			// SQLite 使用单独的连接 owner 和物理池，只有缺少 SQL 事务资源才尝试对应契约。
			sqliteOwners = append(sqliteOwners, name)
			continue
		}
		if err != nil {
			return nil, err
		}
		source, observer, err := readSQLMetricSource(ctx, prepared, name, handle)
		if err != nil {
			return nil, err
		}
		pools.Sources = append(pools.Sources, source)
		waits.Observers = append(waits.Observers, observer)
	}
	var readers []metrics.Reader
	if len(pools.Sources) != 0 {
		pool, err := natx.NewConnectionPoolMetricsSource(pools)
		if err != nil {
			return nil, err
		}
		readers = append(readers, pool)
	}
	if len(sqliteOwners) != 0 {
		pool, err := bindSQLiteConnectionPoolMetrics(ctx, scope, sqliteOwners, sqlite.ConnectionPoolMetricsConfig{
			CatalogLimits: limits.CatalogLimits,
			DomainLimits:  limits.DomainLimits,
		}, func(source sqlite.DataSource) error {
			observer, err := source.ConnectionWaitObserver()
			if err != nil {
				return err
			}
			waits.Observers = append(waits.Observers, observer)
			return nil
		})
		if err != nil {
			return nil, err
		}
		readers = append(readers, pool)
	}
	wait, err := natx.NewConnectionWaitMetricsSource(waits)
	if err != nil {
		return nil, err
	}
	rejections, err := natx.NewConnectionRejectionMetricsSource(natx.ConnectionRejectionMetricsConfig{
		Observers:     waits.Observers,
		CatalogLimits: limits.CatalogLimits,
		DomainLimits:  limits.DomainLimits,
	})
	if err != nil {
		return nil, err
	}
	return append(readers, wait, rejections), nil
}

// readSQLMetricSource 业务作用：借入确切原池与唯一共享观察域，校对组件所有权后保留只读统计所需的身份。
// 参数说明：
// - ctx：同一次原来源借用和归还预算。
// - prepared：当前出口组件冻结的原准备依赖范围。
// - name：预先声明的原来源 owner 名称。
// - handle：从原应用取得的受管事务窄接口。
// 返回：原来源值和只读观察域。公开同名资源或陌生实现不能授予观测权威。
func readSQLMetricSource(ctx context.Context, prepared sqlNotificationPrepareScope, name string, handle Handle[SQLTransactions]) (source natx.Source, observer *natx.ConnectionWaitObserver, err error) {
	err = handle.Use(ctx, func(value SQLTransactions) error {
		if err := prepared.validate(); err != nil {
			return err
		}
		original, ok := value.(sqlTransactions)
		if !ok || original.mapperAuthority == nil {
			return ErrSQLMetricsBinding
		}
		authority := original.mapperAuthority
		if authority.source == nil || original.source != authority.source || handle.owner != authority.owner ||
			prepared.gate != authority.gate || name != authority.config.Name {
			return ErrSQLMetricsBinding
		}
		// 只有实际同代原池可以取得观察；不执行调用方提供的 Identity 或任何业务 SQL。
		source = *authority.source
		var cause error
		observer, cause = natx.NewConnectionWaitObserver(&source)
		return cause
	})
	return source, observer, err
}
