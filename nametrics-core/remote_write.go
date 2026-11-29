package nametrics_core

import (
	"context"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/klauspost/compress/s2"
	"google.golang.org/protobuf/encoding/protowire"
)

// MaxRemoteWriteBytes 限制原 protobuf 和最终 Snappy 块的独立容量。
const MaxRemoteWriteBytes = 16 << 20

// ErrRemoteWriteCapacity 表示完整序列、原正文或压缩正文超出受信限额。
var ErrRemoteWriteCapacity = errors.New("nametrics-core: remote write capacity exceeded")

// RemoteWriteLimits 限制单批展开的序列数以及编码前后的字节数。
type RemoteWriteLimits struct {
	MaxSeries int
	MaxBytes  int
}

type remoteWriteBatch struct {
	data      []byte
	maxBytes  int
	timestamp uint64
}

// DefaultRemoteWriteLimits 业务作用：为单批累计指标提供有限序列和协议容量。
// 参数说明: 无。
// 返回：展开后最多5000个时间序列，原正文和压缩正文各最多1MiB。
func DefaultRemoteWriteLimits() RemoteWriteLimits {
	return RemoteWriteLimits{
		MaxSeries: 5000,
		MaxBytes:  1 << 20,
	}
}

// RemoteWrite 业务作用：将原冻结快照转换为可一次交付给 Prometheus 的 protobuf 和 Snappy block。
// 参数说明：
// - ctx：对同一快照编码、压缩及交付的取消和期限。
// - timestampMillis：所有样本共用的 Unix 毫秒时刻，跨批时间顺序由传输调用者保证。
// - limits：展开序列及原正文和压缩正文容量，均须在支持范围内。
// 返回：整个压缩批次；冲突、超限或取消均不交付部分文档，不执行网络访问。
func (s *Snapshot) RemoteWrite(ctx context.Context, timestampMillis int64, limits RemoteWriteLimits) ([]byte, error) {
	if ctx == nil || s == nil || s.state == nil || limits.MaxSeries < 1 || limits.MaxSeries > MaxMetricSeries ||
		limits.MaxBytes < 1 || limits.MaxBytes > MaxRemoteWriteBytes {
		return nil, ErrInvalid
	}
	state := s.state
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// 预留序列包含全部直方图桶和汇总。超限不能发送一个语义不完整的指标。
	if state.series > limits.MaxSeries {
		return nil, ErrRemoteWriteCapacity
	}
	batch := remoteWriteBatch{
		data:      make([]byte, 0, min(limits.MaxBytes, 4096)),
		maxBytes:  limits.MaxBytes,
		timestamp: uint64(timestampMillis),
	}
	for _, sample := range state.samples {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := batch.sample(sample); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	compressed := s2.EncodeSnappy(nil, batch.data)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(compressed) > limits.MaxBytes {
		return nil, ErrRemoteWriteCapacity
	}
	return compressed[:len(compressed):len(compressed)], nil
}

// sample 业务作用：把一个已校验的样本展开为统一排序的标量或经典累计直方图。
// 参数说明：
// - sample：在原目录审计并冻结的指标样本。
// 返回：完整样本进入本次私有缓冲；标签与系统名称冲突或单批容量不足时拒绝整个批次。
func (b *remoteWriteBatch) sample(sample Sample) error {
	var storage [MaxLabelNames + 2]Label
	labels := append(storage[:0], Label{
		Name:  "__name__",
		Value: sample.Name,
	})
	for _, label := range sample.Labels {
		if label.Name == "__name__" {
			// 时间序列只允许由其目录决定指标名称，不能由普通标签替换或产生歧义。
			return ErrConflict
		}
		if label.Value != "" {
			labels = append(labels, label)
		}
	}
	slices.SortFunc(labels, func(left, right Label) int {
		return strings.Compare(left.Name, right.Name)
	})
	if sample.Kind == Counter {
		return b.series(labels, float64(sample.Counter))
	}
	if sample.Kind == Gauge {
		return b.series(labels, sample.Gauge)
	}
	histogram := sample.Histogram
	nameIndex, _ := slices.BinarySearchFunc(labels, "__name__", compareRemoteLabel)
	bucketIndex, _ := slices.BinarySearchFunc(labels, "le", compareRemoteLabel)
	buckets := slices.Insert(labels, bucketIndex, Label{Name: "le"})
	buckets[nameIndex].Value = sample.Name + "_bucket"
	cumulative := uint64(0)
	for i, bound := range histogram.Bounds {
		amount := histogram.Buckets[i]
		cumulative += min(amount, math.MaxUint64-cumulative)
		buckets[bucketIndex].Value = strconv.FormatFloat(bound, 'f', -1, 64)
		if err := b.series(buckets, float64(cumulative)); err != nil {
			return err
		}
	}
	buckets[bucketIndex].Value = "+Inf"
	if err := b.series(buckets, float64(histogram.Count)); err != nil {
		return err
	}
	labels = slices.Delete(buckets, bucketIndex, bucketIndex+1)
	labels[nameIndex].Value = sample.Name + "_sum"
	if err := b.series(labels, histogram.Sum); err != nil {
		return err
	}
	labels[nameIndex].Value = sample.Name + "_count"
	return b.series(labels, float64(histogram.Count))
}

// compareRemoteLabel 业务作用：按 Prometheus 规范查找系统标签应插入的原排序位置。
// 参数说明：
// - label：原排序标签中的当前项。
// - name：待比较的规范标签名。
// 返回：按字典序比较名称，不消费标签值。
func compareRemoteLabel(label Label, name string) int {
	return strings.Compare(label.Name, name)
}

// series 业务作用：在预先核对可用字节后一次写入完整时间序列及该批次的样本时刻。
// 参数说明：
// - labels：已按字典顺序排列的系统名称及普通标签。
// - value：远端协议的浮点样本值。
// 返回：在容量内追加一个 TimeSeries；不足时保留原私有缓冲，不向宿主返回部分正文。
func (b *remoteWriteBatch) series(labels []Label, value float64) error {
	sampleBytes := protowire.SizeTag(1) + protowire.SizeFixed64() + protowire.SizeTag(2) + protowire.SizeVarint(b.timestamp)
	seriesBytes := protowire.SizeTag(2) + protowire.SizeBytes(sampleBytes)
	for _, label := range labels {
		seriesBytes += protowire.SizeTag(1) + protowire.SizeBytes(remoteLabelBytes(label))
	}
	needed := protowire.SizeTag(1) + protowire.SizeBytes(seriesBytes)
	if needed > b.maxBytes-len(b.data) {
		return ErrRemoteWriteCapacity
	}
	if required := len(b.data) + needed; required > cap(b.data) {
		grown := make([]byte, len(b.data), min(b.maxBytes, max(required, 2*cap(b.data))))
		copy(grown, b.data)
		b.data = grown
	}
	b.data = protowire.AppendTag(b.data, 1, protowire.BytesType)
	b.data = protowire.AppendVarint(b.data, uint64(seriesBytes))
	for _, label := range labels {
		b.data = protowire.AppendTag(b.data, 1, protowire.BytesType)
		b.data = protowire.AppendVarint(b.data, uint64(remoteLabelBytes(label)))
		b.data = protowire.AppendTag(b.data, 1, protowire.BytesType)
		b.data = protowire.AppendString(b.data, label.Name)
		b.data = protowire.AppendTag(b.data, 2, protowire.BytesType)
		b.data = protowire.AppendString(b.data, label.Value)
	}
	b.data = protowire.AppendTag(b.data, 2, protowire.BytesType)
	b.data = protowire.AppendVarint(b.data, uint64(sampleBytes))
	b.data = protowire.AppendTag(b.data, 1, protowire.Fixed64Type)
	b.data = protowire.AppendFixed64(b.data, math.Float64bits(value))
	b.data = protowire.AppendTag(b.data, 2, protowire.VarintType)
	b.data = protowire.AppendVarint(b.data, b.timestamp)
	return nil
}

// remoteLabelBytes 业务作用：计算一个有序标签在远端协议中的实际长度，以便先裁决整行预算。
// 参数说明：
// - label：已经验证的名字及值。
// 返回：Protobuf Label 的完整字段字节数。
func remoteLabelBytes(label Label) int {
	return protowire.SizeTag(1) + protowire.SizeBytes(len(label.Name)) +
		protowire.SizeTag(2) + protowire.SizeBytes(len(label.Value))
}
