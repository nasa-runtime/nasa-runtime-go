package napp

import (
	"context"

	metrics "nasa/nametrics-core"
	"nasa/naweb"
)

// AuthorizationCryptoMetricsOptions 为统一应用出口选择实际挂载的密码路由。
type AuthorizationCryptoMetricsOptions struct {
	// RouteIDs 使用规范 METHOD 和模板。空列表选择该授权组件的全部密码路由。
	RouteIDs []string
}

type applicationCryptoMetricsReader struct {
	gate   *Gate
	reader *naweb.ModernCryptoMetricsReader
}

// publishAuthorizationCryptoMetrics 业务作用：把已准备的真实密码路由加入原应用的固定指标来源集合。
// 参数说明：
// - ctx：授权组件原准备期限。
// - scope：原应用登记范围。
// - handler：完整授权边界，其目录已经与原路由复验一致。
// - routes：选中的规范路由模板或空列表。
// 返回：指标源合规时登记成功；取消、停止或预算拒绝时不新增来源，不连接重放后端。
func publishAuthorizationCryptoMetrics(ctx context.Context, scope *Scope, handler *naweb.AuthorizedHandler, routes []string) error {
	reader, err := handler.ModernCryptoMetrics(routes...)
	if err != nil {
		return err
	}
	gate := scope.gate
	gate.mu.RLock()
	defer gate.mu.RUnlock()
	// 停止与发布使用同一原应用门禁，退役后不能追加新来源。
	if gate.closed {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	directory := scope.directory
	directory.mu.Lock()
	defer directory.mu.Unlock()
	directory.cryptoMetrics = append(directory.cryptoMetrics, &applicationCryptoMetricsReader{
		gate:   gate,
		reader: reader,
	})
	return nil
}

// Catalog 业务作用：交付密码指标固定目录给同一应用的统一指标组。
// 参数说明: 无。
// 返回：原目录的独立句柄，不访问密码或重放后端。
func (source *applicationCryptoMetricsReader) Catalog() (*metrics.Catalog, error) {
	return source.reader.Catalog()
}

// Snapshot 业务作用：只在原应用开放时读取已沉淀的密码统计。
// 参数说明：
// - ctx：本次采集原上下文。
// - limits：统一出口的标签预算。
// 返回：固定本地指标或原应用准入拒绝；读取不启动新的业务及密码操作。
func (source *applicationCryptoMetricsReader) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	if err := source.gate.Admit(func() error { return nil }); err != nil {
		return nil, err
	}
	return source.reader.Snapshot(ctx, limits)
}
