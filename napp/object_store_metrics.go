package napp

import (
	"context"

	metrics "nasa/nametrics-core"
	"nasa/naobject"
)

type applicationObjectMetricsReader struct {
	gate   *Gate
	reader *naobject.ObjectStoreMetricsReader
}

// publishObjectStoreMetrics 业务作用：将本应用已经准备的对象池汇入单一指标源，保持每个指标族的唯一归属。
// 参数说明：
// - ctx：原应用准备期限。
// - scope：拥有当前对象池和指标目录的原应用阶段。
// - stores：全部登记成功的独立对象池。
// 返回：准备完整时发布一份指标源；停止、重复登记或指标合同非法时拒绝。
func publishObjectStoreMetrics(ctx context.Context, scope *Scope, stores []*naobject.S3ObjectStore) error {
	reader, err := naobject.NewObjectStoreMetricsReader(stores...)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	gate := scope.gate
	gate.mu.RLock()
	defer gate.mu.RUnlock()
	// 与应用停止共用门禁，关闭开始后不能发布新的观察权。
	if gate.closed {
		return ErrClosed
	}
	directory := scope.directory
	directory.mu.Lock()
	defer directory.mu.Unlock()
	if directory.objectMetrics != nil {
		return ErrResourceExists
	}
	directory.objectMetrics = &applicationObjectMetricsReader{
		gate:   gate,
		reader: reader,
	}
	return nil
}

// ObjectStoreMetrics 业务作用：向已开放的应用交付全部启用对象池的单一聚合指标源。
// 参数说明: 无。
// 返回：与原应用绑定的只读指标源。未启用、仍在准备或已关闭时返回对应错误。
func (a *Application) ObjectStoreMetrics() (metrics.Reader, error) {
	if a == nil || a.gate == nil || a.directory == nil {
		return nil, ErrResourceInvalid
	}
	var reader metrics.Reader
	err := a.gate.Admit(func() error {
		a.directory.mu.Lock()
		defer a.directory.mu.Unlock()
		if a.directory.objectMetrics == nil {
			return ErrResourceMissing
		}
		reader = a.directory.objectMetrics
		return nil
	})
	return reader, err
}

// Catalog 业务作用：公布原应用对象指标的固定目录，供统一出口校验形状与配额。
// 参数说明: 无。
// 返回：同一静态定义的独立句柄，不取得运行期采集资格。
func (r *applicationObjectMetricsReader) Catalog() (*metrics.Catalog, error) {
	return r.reader.Catalog()
}

// Snapshot 业务作用：通过原应用接纳门禁取得对象指标抓取资格，然后读取本地累计事实。
// 参数说明：
// - ctx：抓取取消和期限。
// - limits：抓取整批标签值的累计预算。
// 返回：原应用聚合快照或拒绝；已经受理的本地读取可以完成，期间不借用连接或认证材料。
func (r *applicationObjectMetricsReader) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	// 停止后拒绝新的抓取，已经开放的本地计数读取不影响物理对象池退役。
	if err := r.gate.Admit(func() error {
		return nil
	}); err != nil {
		return nil, err
	}
	return r.reader.Snapshot(ctx, limits)
}
