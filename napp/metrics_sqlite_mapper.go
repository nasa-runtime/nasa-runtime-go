package napp

import (
	"context"

	mapper "nasa/namapper-sqlite"
)

// ProvideSQLiteMapperMetrics 业务作用：为应用 SQL 出口登记当前 SQLite 文件来源的原 Mapper 指标。
// 参数说明：
// - ctx：原准备、来源借用及指标登记的同一预算。
// - scope：Mapper 组件的原准备作用域，必须直接依赖每个客户端的实际来源组件。
// - clients：已绑定原 SQLite 文件来源的 Mapper 客户端，最多 64 个。
// 返回：本组件发布独立的只读指标能力，外来代次、未授权来源、登记关闭或超额时拒绝，不执行 SQL 或持有关闭权。
func ProvideSQLiteMapperMetrics(ctx context.Context, scope *Scope, clients ...*mapper.Client) error {
	if ctx == nil || !validResourceScope(scope) || len(clients) == 0 || len(clients) > maxSQLMetricSources {
		return ErrSQLMetricsBinding
	}
	frozen := make([]mapper.Client, 0, len(clients))
	for _, client := range clients {
		if client == nil {
			return ErrSQLMetricsBinding
		}
		frozen = append(frozen, *client)
	}
	prepared := mapperMetricsPrepareScope(scope)
	if err := prepared.validate(); err != nil {
		return err
	}
	readers := make([]mapperMetricReaderFactory, 0, len(frozen))
	for index := range frozen {
		client := &frozen[index]
		identity, err := client.Identity()
		if err != nil || identity.OwnerID == 0 {
			return ErrSQLMetricsBinding
		}
		handle, err := Lookup[SQLiteSource](scope, identity.Name, SQLiteSourceResource)
		if err != nil {
			return err
		}
		err = handle.Use(ctx, func(value SQLiteSource) error {
			if err := prepared.validate(); err != nil {
				return err
			}
			// 同名文件、业务包装与旧来源均不能取得当前组件指标权威，只认可原受管来源的私有绑定。
			original, ok := value.(sqliteSourceResource)
			if !ok || original.authority == nil {
				return ErrSQLMetricsBinding
			}
			authority := original.authority
			if authority.owner != handle.owner || authority.gate != prepared.gate || authority.source != original.source || authority.identity != identity {
				return ErrSQLMetricsBinding
			}
			actual, err := original.source.Identity()
			if err != nil || actual != identity {
				return ErrSQLMetricsBinding
			}
			return nil
		})
		if err != nil {
			return err
		}
		readers = append(readers, client.DatasourceMetrics)
	}
	return provideMapperMetricReaders(ctx, prepared, sqliteMapperMetricsResource, readers)
}
