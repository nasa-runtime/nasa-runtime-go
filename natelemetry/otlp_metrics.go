package natelemetry

import (
	"context"
	"errors"

	metrics "nasa/nametrics-core"
)

var ErrOTLPMetrics = errors.New("natelemetry: invalid OTLP metrics snapshot")

// OTLPMetricTimes 是本次累积数据的起点和实际快照时刻。Gauge 只使用快照时刻。
type OTLPMetricTimes struct {
	StartUnixNano uint64
	TimeUnixNano  uint64
}

// MetricSink 业务作用：同步提交一个同代中立指标快照。
// 参数说明：
// - ctx：快照编码与实际提交的共同期限。
// - snapshot：已通过原目录与容量校验的完整不可变快照。
// - times：本次累积时间范围及实际采样 Unix 纳秒。
// 返回：Collector 确认或没有样本时成功，其它结果保留固定失败分类。
type MetricSink func(ctx context.Context, snapshot *metrics.Snapshot, times OTLPMetricTimes) error

// NewOTLPHTTPMetricSink 业务作用：为固定的 Collector 装配中立指标快照的 OTLP/HTTP 导出入口。
// 参数说明：
// - config：完整指标端点、与跨度一致的资源身份、协议格式及原宿主拥有的传输。
// 返回：同步导出函数，配置错误时拒绝，不启动后台采集或调用外部资源。
func NewOTLPHTTPMetricSink(config OTLPHTTPConfig) (MetricSink, error) {
	client, err := newOTLPHTTP(config)
	if err != nil {
		return nil, err
	}
	return client.sendMetrics, nil
}

// sendMetrics 业务作用：从同一中立快照取得有实际采样的指标族并一次提交完整编码。
// 参数说明：
// - ctx：实际复制、编码和调用预算。
// - snapshot：不可变的已校验快照，定义与样本共用同代目录。
// - times：固定的累积起点和快照时刻。
// 返回：确认发送或空快照成功。无效输入和取消不会发出部分指标。
func (e *otlpHTTP) sendMetrics(ctx context.Context, snapshot *metrics.Snapshot, times OTLPMetricTimes) error {
	if ctx == nil || snapshot == nil || times.StartUnixNano > times.TimeUnixNano {
		return ErrOTLPMetrics
	}
	families, err := snapshot.Families(ctx)
	if err != nil {
		return errors.Join(ErrOTLPMetrics, err)
	}
	if len(families) == 0 {
		return nil
	}
	if e.encoding == OTLPProtobuf {
		return e.post(ctx, "application/x-protobuf", encodeOTLPMetricProtobuf(e.resource, families, times))
	}
	payload, err := encodeOTLPMetricJSON(e.resource, families, times)
	if err != nil {
		return ErrOTLPMetrics
	}
	return e.post(ctx, "application/json", payload)
}
