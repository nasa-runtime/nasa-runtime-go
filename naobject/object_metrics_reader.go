package naobject

import (
	"context"
	"slices"

	metrics "nasa/nametrics-core"
)

const (
	objectRequestsMetric = "naobject_requests_total"
	objectBytesMetric    = "naobject_transferred_bytes_total"
	objectDurationMetric = "naobject_request_duration_seconds"
)

// ObjectStoreMetricsReader 汇总多个原对象池到一个固定指标目录，不接管任何业务资源。
type ObjectStoreMetricsReader struct {
	stores  []*S3ObjectStore
	catalog *metrics.Catalog
}

// NewObjectStoreMetricsReader 业务作用：为原对象池建立单一聚合指标源，避免多 bucket 重复占用同名指标族。
// 参数说明：
// - stores：需要统计的互不重复原对象池，空列表发布上传和下载零值。
// 返回：可交给 nametrics-core 及其出口的读者，无效或重复池拒绝。
func NewObjectStoreMetricsReader(stores ...*S3ObjectStore) (*ObjectStoreMetricsReader, error) {
	seen := make(map[*s3ObjectState]struct{}, len(stores))
	for _, store := range stores {
		if store == nil || store.state == nil {
			return nil, metrics.ErrInvalid
		}
		if _, exists := seen[store.state]; exists {
			return nil, metrics.ErrConflict
		}
		seen[store.state] = struct{}{}
	}
	catalog, err := newObjectMetricsCatalog()
	if err != nil {
		return nil, err
	}
	return &ObjectStoreMetricsReader{
		stores:  slices.Clone(stores),
		catalog: catalog,
	}, nil
}

// Catalog 业务作用：公布固定指标定义与标签域，供统一采集目录验收。
// 参数说明: 无。
// 返回：隔离的目录句柄，未构造的读者拒绝。
func (r *ObjectStoreMetricsReader) Catalog() (*metrics.Catalog, error) {
	if r == nil || r.catalog == nil {
		return nil, metrics.ErrInvalid
	}
	catalog := *r.catalog
	return &catalog, nil
}

// Snapshot 业务作用：把多个原对象池的累计值合并成供统一指标出口读取的结构化快照。
// 参数说明：
// - ctx：本轮本地采集的取消与期限。
// - limits：整个快照的标签值字节预算。
// 返回：三族固定样本，取消或形状、预算无效时拒绝整批；不发送对象请求。
func (r *ObjectStoreMetricsReader) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	if ctx == nil || r == nil || r.catalog == nil {
		return nil, metrics.ErrInvalid
	}
	var total objectMetricValues
	for _, store := range r.stores {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		values := store.objectMetricValues()
		total.uploaded = addObjectCount(total.uploaded, values.uploaded)
		total.downloaded = addObjectCount(total.downloaded, values.downloaded)
		for index, operation := range values.operations {
			sum := &total.operations[index]
			for outcome, count := range operation.requests {
				sum.requests[outcome] = addObjectCount(sum.requests[outcome], count)
			}
			for bucket, count := range operation.buckets {
				sum.buckets[bucket] = addObjectCount(sum.buckets[bucket], count)
			}
			sum.seconds += operation.seconds
		}
	}
	return r.catalog.FreezeSnapshot(ctx, objectMetricSamples(total), limits)
}

// newObjectMetricsCatalog 业务作用：登记对象动作、封闭结局和确认字节的完整指标形状。
// 参数说明: 无。
// 返回：互斥的三族定义。动态来源名称、对象路径与远端状态细节均不能成为标签。
func newObjectMetricsCatalog() (*metrics.Catalog, error) {
	operations := make([][]string, 0, len(objectOperations))
	requests := make([][]string, 0, len(objectOperations)*len(objectOutcomes))
	for _, operation := range objectOperations {
		operations = append(operations, []string{operation})
		for _, outcome := range objectOutcomes {
			requests = append(requests, []string{operation, outcome})
		}
	}
	shapes := []struct {
		descriptor metrics.Descriptor
		values     [][]string
	}{
		{
			descriptor: metrics.Descriptor{
				Name:       objectRequestsMetric,
				Kind:       metrics.Counter,
				Help:       "对象存储操作按封闭结局分类的累计请求数。",
				LabelNames: []string{"operation", "outcome"},
			},
			values: requests,
		},
		{
			descriptor: metrics.Descriptor{
				Name:       objectBytesMetric,
				Kind:       metrics.Counter,
				Help:       "成功上传或下载的对象字节总数。",
				LabelNames: []string{"direction"},
			},
			values: [][]string{{"upload"}, {"download"}},
		},
		{
			descriptor: metrics.Descriptor{
				Name:            objectDurationMetric,
				Kind:            metrics.Histogram,
				Help:            "对象操作完整返回业务结局的耗时秒数。取消结局由 naobject_requests_total 记录。",
				Unit:            "seconds",
				LabelNames:      []string{"operation"},
				HistogramBounds: objectDurationBounds[:],
			},
			values: operations,
		},
	}
	families := make([]metrics.FamilyConfig, 0, len(shapes))
	for _, shape := range shapes {
		domain, err := metrics.NewLabelDomain(metrics.LabelDomainConfig{
			LabelNames: shape.descriptor.LabelNames,
			Values:     shape.values,
			Limits:     metrics.DefaultLabelDomainLimits(),
		})
		if err != nil {
			return nil, err
		}
		families = append(families, metrics.FamilyConfig{
			Descriptor:   shape.descriptor,
			MaxLabelSets: uint64(len(shape.values)),
			Domain:       domain,
		})
	}
	return metrics.NewCatalog(families, metrics.DefaultLimits())
}

// objectMetricSamples 业务作用：按统一目录展开合并的有界对象指标。
// 参数说明：
// - total：当前抓取的累计计数、成功字节与分桶时延。
// 返回：两个方向字节计数及有观测的结局与时延，直方图总数来自同一组完整桶。
func objectMetricSamples(total objectMetricValues) []metrics.Sample {
	out := []metrics.Sample{
		{
			Name:    objectBytesMetric,
			Kind:    metrics.Counter,
			Counter: total.uploaded,
			Labels: []metrics.Label{{
				Name:  "direction",
				Value: "upload",
			}},
		},
		{
			Name:    objectBytesMetric,
			Kind:    metrics.Counter,
			Counter: total.downloaded,
			Labels: []metrics.Label{{
				Name:  "direction",
				Value: "download",
			}},
		},
	}
	for operation, values := range total.operations {
		label := metrics.Label{
			Name:  "operation",
			Value: objectOperations[operation],
		}
		for outcome, count := range values.requests {
			if count != 0 {
				out = append(out, metrics.Sample{
					Name:    objectRequestsMetric,
					Kind:    metrics.Counter,
					Counter: count,
					Labels: []metrics.Label{
						label,
						{
							Name:  "outcome",
							Value: objectOutcomes[outcome],
						},
					},
				})
			}
		}
		if count := objectBucketCount(values.buckets[:]); count != 0 {
			out = append(out, metrics.Sample{
				Name:   objectDurationMetric,
				Kind:   metrics.Histogram,
				Labels: []metrics.Label{label},
				Histogram: &metrics.HistogramValue{
					Bounds:  objectDurationBounds[:],
					Buckets: values.buckets[:],
					Sum:     values.seconds,
					Count:   count,
				},
			})
		}
	}
	return out
}
