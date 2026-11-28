package napp

import (
	"context"

	"nasa/nafka"
	metrics "nasa/nametrics-core"
)

// schemaRegistryMetricsReader 仅对外提供本应用固定的聚合指标目录和采集，不交付客户端控制权。
type schemaRegistryMetricsReader struct {
	owner  *schemaRegistryOwner
	reader *nafka.SchemaRegistryMetricsReader
}

// publishMetrics 业务作用：为本应用启用的全部 Registry 发布一份独立聚合读者，避免同族重复发布。
// 参数说明：
// - ctx：原应用准备期限。
// - directory：实际持有该组客户端的应用目录。
// 返回：固定聚合读者已经登记，注册冲突或准备失权时拒绝交付。
func (o *schemaRegistryOwner) publishMetrics(ctx context.Context, directory *directory) error {
	reader, err := nafka.NewSchemaRegistryMetricsReader(o.clients...)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	o.gate.mu.RLock()
	defer o.gate.mu.RUnlock()
	if o.gate.closed {
		// 停机优先后不再增加可供业务抓取的来源，已经取得的物理客户端仍归同一清理链。
		return ErrClosed
	}
	directory.mu.Lock()
	defer directory.mu.Unlock()
	if directory.schemaMetrics != nil {
		return ErrResourceExists
	}
	directory.schemaMetrics = &schemaRegistryMetricsReader{
		owner:  o,
		reader: reader,
	}
	return nil
}

// SchemaRegistryMetrics 业务作用：向已接流的应用交付该代唯一的 Registry 聚合读者。
// 参数说明: 无。
// 返回：可加入指标组合源的固定读者；未启用 Registry 或原应用仍在准备、已停止时拒绝。
func (a *Application) SchemaRegistryMetrics() (metrics.Reader, error) {
	if a == nil || a.gate == nil || a.directory == nil {
		return nil, ErrResourceInvalid
	}
	var reader metrics.Reader
	err := a.gate.Admit(func() error {
		a.directory.mu.Lock()
		defer a.directory.mu.Unlock()
		if a.directory.schemaMetrics == nil {
			return ErrResourceMissing
		}
		reader = a.directory.schemaMetrics
		return nil
	})
	return reader, err
}

// Catalog 业务作用：交付固定的 Registry 指标族、描述和封闭标签域。
// 参数说明: 无。
// 返回：原目录副本，供指标出口验证，不取得新采集资格。
func (r *schemaRegistryMetricsReader) Catalog() (*metrics.Catalog, error) {
	return r.reader.Catalog()
}

// Snapshot 业务作用：在原应用持有读者采集责任期间聚合所有启用 Registry 的实际计数。
// 参数说明：
// - ctx：抓取实际范围。
// - limits：当前抓取的累计标签字节额度。
// 返回：原聚合快照或原错误；应用关门后拒绝新采集，已受理采集退出前仍属原资源责任。
func (r *schemaRegistryMetricsReader) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	if err := r.owner.admit(); err != nil {
		return nil, err
	}
	defer r.owner.calls.Done()
	return r.reader.Snapshot(ctx, limits)
}
