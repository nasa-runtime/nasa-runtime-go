package nametrics_core

import (
	"context"
	"errors"
	"math"
	"strconv"
)

const PrometheusContentType = "text/plain; version=0.0.4; charset=utf-8"
const MaxPrometheusBytes = 16 * 1024 * 1024

var ErrPrometheusCapacity = errors.New("nametrics-core: prometheus byte capacity exceeded")

type PrometheusLimits struct {
	MaxBytes int
}

type prometheusBuffer struct {
	data []byte
	max  int
	err  error
}

// DefaultPrometheusLimits 业务作用：为一次完整指标文本交付预设独立的有限字节预算。
// 参数说明: 无。
// 返回：最大1MiB的配置；文本预算与静态时间序列预算分别生效。
func DefaultPrometheusLimits() PrometheusLimits {
	return PrometheusLimits{MaxBytes: 1024 * 1024}
}

// Prometheus 业务作用：将原冻结快照编码完整有界Prometheus文本，供宿主选择传输层。
// 参数说明：
// - ctx：覆盖分组和编码的取消预算，取消不交付部分文本。
// - limits：完整文本的字节上限，必须为1字节至16MiB。
// 返回：独立拥有的HELP、TYPE和样本文本，非空正文以换行结束；无效输入、超限或取消返回nil及错误，不执行I/O或安装HTTP路由。
func (s *Snapshot) Prometheus(ctx context.Context, limits PrometheusLimits) ([]byte, error) {
	if ctx == nil || s == nil || s.state == nil || limits.MaxBytes < 1 || limits.MaxBytes > MaxPrometheusBytes {
		return nil, ErrInvalid
	}
	// ctx可执行宿主代码，先固定原快照身份，防止检查取消时公共句柄被替换而改读其它样本。
	state := s.state
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	groups := make([][]int, len(state.catalog.families))
	for i, sample := range state.samples {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		family := state.catalog.lookup[sample.Name]
		groups[family] = append(groups[family], i)
	}
	buffer := prometheusBuffer{
		data: make([]byte, 0, min(limits.MaxBytes, 4096)),
		max:  limits.MaxBytes,
	}
	for familyIndex, family := range state.catalog.families {
		descriptor := family.descriptor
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
		for _, sampleIndex := range groups[familyIndex] {
			sample := state.samples[sampleIndex]
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			buffer.sample(sample)
			if buffer.err != nil {
				// 完整族与累计桶是一次交付合同，字节不足不能把前缀伪装成完整快照。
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
func (b *prometheusBuffer) text(value string) {
	if b.err != nil {
		return
	}
	if len(value) > b.max-len(b.data) {
		b.err = ErrPrometheusCapacity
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
func (b *prometheusBuffer) escaped(value string, label bool) {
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
func (b *prometheusBuffer) labels(labels []Label, le string) {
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

// unsigned 业务作用：完整编码累计计数，避免经过float64导致大整数舍入。
// 参数说明：
// - value：原快照中的uint64计数。
// 返回：追加十进制数字，不改变原饱和语义。
func (b *prometheusBuffer) unsigned(value uint64) {
	var scratch [20]byte
	b.text(string(strconv.AppendUint(scratch[:0], value, 10)))
}

// sample 业务作用：把固定样本编码为标量或累计直方图，保留原非累计桶的饱和语义。
// 参数说明：
// - sample：由原目录审计并独立冻结的样本。
// 返回：追加一个标量行，或有限桶、+Inf、sum与count；不修改快照。
func (b *prometheusBuffer) sample(sample Sample) {
	if sample.Kind != Histogram {
		b.text(sample.Name)
		b.labels(sample.Labels, "")
		b.text(" ")
		if sample.Kind == Counter {
			b.unsigned(sample.Counter)
		} else {
			b.text(strconv.FormatFloat(sample.Gauge, 'g', -1, 64))
		}
		b.text("\n")
		return
	}
	histogram := sample.Histogram
	cumulative := uint64(0)
	for i, amount := range histogram.Buckets {
		if amount > math.MaxUint64-cumulative {
			cumulative = math.MaxUint64
		} else {
			cumulative += amount
		}
		le := "+Inf"
		if i < len(histogram.Bounds) {
			le = strconv.FormatFloat(histogram.Bounds[i], 'f', -1, 64)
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
	b.text(strconv.FormatFloat(histogram.Sum, 'g', -1, 64))
	b.text("\n")
	b.text(sample.Name)
	b.text("_count")
	b.labels(sample.Labels, "")
	b.text(" ")
	b.unsigned(histogram.Count)
	b.text("\n")
}
