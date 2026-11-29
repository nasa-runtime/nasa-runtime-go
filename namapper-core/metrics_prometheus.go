package namapper_core

import (
	"context"
	"errors"
	"strconv"
)

const MapperPrometheusContentType = "text/plain; version=0.0.4; charset=utf-8"
const MaxMapperPrometheusBytes = 16 * 1024 * 1024

var ErrMapperPrometheusCapacity = errors.New("namapper-core: prometheus byte capacity exceeded")

type MapperPrometheusLimits struct {
	MaxBytes int
}

type mapperPrometheusBuffer struct {
	data []byte
	max  int
	err  error
}

// DefaultMapperPrometheusLimits 业务作用：为一次完整指标文本交付预设独立的有限字节预算。
// 参数说明: 无。
// 返回：最大1MiB的配置；文本预算与静态时间序列预算分别生效。
func DefaultMapperPrometheusLimits() MapperPrometheusLimits {
	return MapperPrometheusLimits{MaxBytes: 1024 * 1024}
}

// Prometheus 业务作用：将原指标观察域的独立快照编码为有界Prometheus文本，供宿主交付。
// 参数说明：
// - ctx：覆盖读取、转换和编码的取消预算，取消不交付部分文本。
// - limits：完整文本的字节上限，必须为1至16MiB。
// 返回：独立拥有的 HELP、TYPE 和样本文本，遵守原来源的行数发布政策；无效输入、超限或取消整体拒绝。
func (s *MapperMetricsSource) Prometheus(ctx context.Context, limits MapperPrometheusLimits) ([]byte, error) {
	if ctx == nil || s == nil || s.state == nil || limits.MaxBytes < 1 || limits.MaxBytes > MaxMapperPrometheusBytes {
		return nil, ErrMapperMetricsInvalid
	}
	// ctx可执行宿主代码，先固定原身份，防止检查取消时公共句柄被替换而改读其它观察域。
	frozen := MapperMetricsSource{state: s.state}
	samples, err := frozen.Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	descriptors, err := frozen.Descriptors()
	if err != nil {
		return nil, err
	}
	return encodeMapperPrometheus(ctx, descriptors, samples, limits)
}

// Prometheus 业务作用：只编码原逻辑调用族的完整有界文本，不把未提供的物理执行观察补成零值族。
// 参数说明：
// - ctx：纯读取、转换与编码的总取消预算。
// - limits：完整文本的独立正字节上限，最多MaxMapperPrometheusBytes。
// 返回：拥有型完整HELP/TYPE/样本文本；无效输入、超限或取消不交付前缀，不执行I/O或安装路由。
func (s *MapperCallMetricsSource) Prometheus(ctx context.Context, limits MapperPrometheusLimits) ([]byte, error) {
	if ctx == nil || s == nil || s.state == nil || limits.MaxBytes < 1 || limits.MaxBytes > MaxMapperPrometheusBytes {
		return nil, ErrMapperMetricsInvalid
	}
	state := s.state
	samples, err := (&MapperCallMetricsSource{state: state}).Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	return encodeMapperPrometheus(ctx, mapperCallMetricDescriptors(), samples, limits)
}

// Prometheus 业务作用：只编码原stream方法的完整流文本，不补入逻辑调用或数据库尝试族。
// 参数说明：
// - ctx：纯读取、转换及编码预算，不执行SQL或改变流状态。
// - limits：完整文本的独立正字节上限，最多MaxMapperPrometheusBytes。
// 返回：拥有型完整文本；无效、超限或取消不交付前缀，不安装路由或启动采集。
func (s *MapperStreamMetricsSource) Prometheus(ctx context.Context, limits MapperPrometheusLimits) ([]byte, error) {
	if ctx == nil || s == nil || s.state == nil || limits.MaxBytes < 1 || limits.MaxBytes > MaxMapperPrometheusBytes {
		return nil, ErrMapperMetricsInvalid
	}
	state := s.state
	samples, err := (&MapperStreamMetricsSource{state: state}).Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	return encodeMapperPrometheus(ctx, mapperStreamMetricDescriptors(), samples, limits)
}

// encodeMapperPrometheus 业务作用：共用固定描述与完整样本的有界编码，不因观察域组合不同而改变转义、单位或累计桶合同。
// 参数说明：
// - ctx：原纯采集预算，不在编码中续期。
// - descriptors：本包选择的完整固定族，调用期间只读。
// - samples：已经完整生成的独立样本，仅包含对应观察域事实。
// - limits：调用入口已验证的完整文本字节上限。
// 返回：完整且换行结束的拥有型文本，超限或取消返回nil，不交付部分族或直方图。
func encodeMapperPrometheus(ctx context.Context, descriptors []MapperMetricDescriptor, samples []MapperMetricSample, limits MapperPrometheusLimits) ([]byte, error) {
	buffer := mapperPrometheusBuffer{
		data: make([]byte, 0, min(limits.MaxBytes, 4096)),
		max:  limits.MaxBytes,
	}
	for _, descriptor := range descriptors {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		buffer.text("# HELP ")
		buffer.text(descriptor.Name)
		buffer.text(" ")
		buffer.escaped(descriptor.Help, false)
		buffer.text("\n# TYPE ")
		buffer.text(descriptor.Name)
		buffer.text(" ")
		buffer.text(string(descriptor.Kind))
		buffer.text("\n")
		for _, sample := range samples {
			if sample.Name != descriptor.Name {
				continue
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			buffer.sample(sample)
			if buffer.err != nil {
				// 完整族与累计桶是一次交付合同，字节不足不能把前缀伪装成完整采集。
				return nil, buffer.err
			}
		}
		if buffer.err != nil {
			return nil, buffer.err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return buffer.data[:len(buffer.data):len(buffer.data)], nil
}

// text 业务作用：在复制前执行剩余字节门禁，约束文本缓冲区的长度和底层容量。
// 参数说明：
// - value：本次要追加的完整片段，不包含需要再次解释的格式占位符。
// 返回：预算足够时复制；否则保留容量错误，后续追加均不分配或写入。
func (b *mapperPrometheusBuffer) text(value string) {
	if b.err != nil {
		return
	}
	if len(value) > b.max-len(b.data) {
		b.err = ErrMapperPrometheusCapacity
		return
	}
	required := len(b.data) + len(value)
	if required > cap(b.data) {
		capacity := min(b.max, max(required, 2*cap(b.data)))
		data := make([]byte, len(b.data), capacity)
		copy(data, b.data)
		b.data = data
	}
	b.data = append(b.data, value...)
}

// escaped 业务作用：保持UTF-8原文并转义协议分隔字符，避免标签或说明改变文本的行结构。
// 参数说明：
// - value：原始标签值或HELP说明。
// - label：标签值还需要转义双引号；HELP保留普通引号。
// 返回：追加转义后的片段，超过总预算时停止，不建立随原文大小增长的临时字符串。
func (b *mapperPrometheusBuffer) escaped(value string, label bool) {
	start := 0
	for i := 0; i < len(value); i++ {
		escape := ""
		switch value[i] {
		case '\\':
			escape = "\\\\"
		case '\n':
			escape = "\\n"
		case '"':
			if label {
				escape = "\\\""
			}
		}
		if escape != "" {
			b.text(value[start:i])
			b.text(escape)
			start = i + 1
		}
		if b.err != nil {
			return
		}
	}
	b.text(value[start:])
}

// labels 业务作用：按固定目录顺序编码标签，并只为直方图追加le边界。
// 参数说明：
// - labels：原快照的固定标签列表。
// - le：非空时为该桶的有限秒上界或+Inf。
// 返回：追加完整标签集合；不创建新标签名或动态标签状态。
func (b *mapperPrometheusBuffer) labels(labels []MapperMetricLabel, le string) {
	if len(labels) == 0 && le == "" {
		return
	}
	b.text("{")
	for i, label := range labels {
		if i > 0 {
			b.text(",")
		}
		b.text(label.Name)
		b.text("=\"")
		b.escaped(label.Value, true)
		b.text("\"")
	}
	if le != "" {
		if len(labels) > 0 {
			b.text(",")
		}
		b.text("le=\"")
		b.text(le)
		b.text("\"")
	}
	b.text("}")
}

// unsigned 业务作用：完整编码累计计数与在途整数，避免经过float64导致大整数舍入。
// 参数说明：
// - value：原快照中的uint64事实。
// 返回：追加十进制数字，不改变原饱和语义。
func (b *mapperPrometheusBuffer) unsigned(value uint64) {
	var scratch [20]byte
	b.text(string(strconv.AppendUint(scratch[:0], value, 10)))
}

// sample 业务作用：把固定样本编码为标量或累计直方图，保留原非累计桶的饱和语义。
// 参数说明：
// - sample：由同一原指标源生成、与固定descriptor匹配的独立样本。
// 返回：追加一个标量行，或有限桶、+Inf、sum与count；不修改快照。
func (b *mapperPrometheusBuffer) sample(sample MapperMetricSample) {
	if sample.Kind != MapperMetricHistogramKind {
		b.text(sample.Name)
		b.labels(sample.Labels, "")
		b.text(" ")
		b.unsigned(sample.Value)
		b.text("\n")
		return
	}
	histogram := sample.Histogram
	cumulative := uint64(0)
	for i, amount := range histogram.Buckets {
		mapperCallAdd(&cumulative, amount)
		le := "+Inf"
		if i < len(histogram.BoundsSeconds) {
			le = strconv.FormatFloat(histogram.BoundsSeconds[i], 'f', -1, 64)
		}
		b.text(sample.Name)
		b.text("_bucket")
		b.labels(sample.Labels, le)
		b.text(" ")
		b.unsigned(cumulative)
		b.text("\n")
		if b.err != nil {
			return
		}
	}
	b.text(sample.Name)
	b.text("_sum")
	b.labels(sample.Labels, "")
	b.text(" ")
	b.text(strconv.FormatFloat(histogram.SumSeconds, 'g', -1, 64))
	b.text("\n")
	b.text(sample.Name)
	b.text("_count")
	b.labels(sample.Labels, "")
	b.text(" ")
	b.unsigned(histogram.Count)
	b.text("\n")
}
