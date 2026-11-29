package natelemetry

import (
	"errors"
	"math"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

const (
	MaxSpanNameBytes       = 256
	MaxSpanAttributes      = 32
	MaxSpanAttributeBytes  = 512
	MaxSpanRecordTextBytes = 8192
)

var ErrSpanInvalid = errors.New("natelemetry: invalid span declaration")

// SpanKind 使用 OTLP wire 约定的跨度角色编号。
type SpanKind uint8

const (
	SpanInternal SpanKind = iota + 1
	SpanServer
	SpanClient
	SpanProducer
	SpanConsumer
)

// SpanAttribute 是经调用方审核的低基数字符串属性。
type SpanAttribute struct {
	Key   string
	Value string
}

// SpanOptions 描述本次操作的稳定名称、角色和有界属性。
type SpanOptions struct {
	Name       string
	Kind       SpanKind
	Attributes []SpanAttribute
}

// SpanRecord 是交给宿主导出的完整跨度。根跨度的 ParentSpanID 为零，HTTPStatusCode 为零表示缺席。
type SpanRecord struct {
	Name           string
	Context        TraceContext
	ParentSpanID   [8]byte
	Kind           SpanKind
	StartUnixNano  uint64
	EndUnixNano    uint64
	HTTPStatusCode uint16
	Attributes     []SpanAttribute
}

// SpanExportOutcome 报告本地入队事实，与远端导出回执独立。
type SpanExportOutcome uint8

const (
	SpanEnqueued SpanExportOutcome = iota + 1
	SpanDroppedQueueFull
	SpanDroppedClosed
	SpanDroppedUnsampled
	SpanAlreadyFinished
)

// SpanRecorder 只提供采样、跨度建档与入队，不拥有导出任务的取消权限。
type SpanRecorder struct {
	state *spanExporterState
}

// Span 可通过完成或 defer 提交同一次跨度，句柄副本共享一次完成权。
type Span struct {
	state *spanState
}

type spanState struct {
	exporter *spanExporterState
	record   SpanRecord
	bytes    int
	finished atomic.Bool
}

// ShouldSampleRoot 业务作用：用宿主冻结的采样率裁决一条没有上游身份的新链路。
// 参数说明: 无。
// 返回：根应标为采样时为真。已有上游决定须沿原标志传播。
func (r SpanRecorder) ShouldSampleRoot() bool {
	return r.state != nil && r.state.rootSampleRatio > 0 &&
		(r.state.rootSampleRatio == 1 || rand.Float64() < r.state.rootSampleRatio)
}

// Start 业务作用：继承上游完整标志并在本次业务范围派生新的跨度，与该跨度同 ID 传播和记录。
// 参数说明：
// - parent：有效父传播上下文。
// - options：低基数名称、协议角色及调用方确认可导出的属性。
// 返回：一次性完成句柄。无效声明拒绝。未采样子跨度仍可用于下游传播。
func (r SpanRecorder) Start(parent TraceContext, options SpanOptions) (*Span, error) {
	if r.state == nil || !parent.Valid() {
		return nil, ErrSpanInvalid
	}
	current, _ := parent.Child(RandomSpanID())
	return r.start(current, parent.spanID, options)
}

// StartRoot 业务作用：孤立业务入口使用冻结的本地采样决定建立一次根跨度。
// 参数说明：
// - options：低基数名称、固定角色及已脱敏的属性。
// 返回：带独立根身份的完成句柄，无效声明失败。未采样根仍拥有传播身份。
func (r SpanRecorder) StartRoot(options SpanOptions) (*Span, error) {
	if r.state == nil {
		return nil, ErrSpanInvalid
	}
	return r.start(NewRoot(r.ShouldSampleRoot()), [8]byte{}, options)
}

// start 业务作用：在业务开始阶段复制待导出的低基数数据，冻结原身份及实际开始时刻。
// 参数说明：
// - current：已经裁决采样的当前传播上下文。
// - parentID：上游跨度身份，根跨度使用零值。
// - options：本次完整且独占的配置输入。
// 返回：构造出本次业务拥有的一次性跨度，失败不产生排队责任。
func (r SpanRecorder) start(current TraceContext, parentID [8]byte, options SpanOptions) (*Span, error) {
	bytes, err := spanTextSize(options.Name, options.Kind, options.Attributes)
	if err != nil {
		return nil, err
	}
	return &Span{state: &spanState{
		exporter: r.state,
		bytes:    bytes,
		record: SpanRecord{
			Name:          strings.Clone(options.Name),
			Context:       current,
			ParentSpanID:  parentID,
			Kind:          options.Kind,
			StartUnixNano: unixSpanNanos(time.Now()),
			Attributes:    cloneSpanAttributes(options.Attributes),
		},
	}}, nil
}

// Context 业务作用：读取本次跨度已经固定的传播身份。
// 参数说明: 无。
// 返回：同一份不可变上下文。空句柄返回零值。
func (s *Span) Context() TraceContext {
	if s == nil || s.state == nil {
		return TraceContext{}
	}
	return s.state.record.Context
}

// Finish 业务作用：结束一次跨度并尝试非阻塞入队，取消或提前返回时可 defer Finish(0)。
// 参数说明：
// - httpStatusCode：已知的 HTTP 状态码，非 HTTP 或未收到状态码时传零。
// 返回：该跨度的唯一入队结局。再次完成只报告已完成，不新增队列记录或丢弃计数。
func (s *Span) Finish(httpStatusCode uint16) SpanExportOutcome {
	if s == nil || s.state == nil || !s.state.finished.CompareAndSwap(false, true) {
		return SpanAlreadyFinished
	}
	state := s.state
	record := state.record
	record.EndUnixNano = max(record.StartUnixNano, unixSpanNanos(time.Now()))
	record.HTTPStatusCode = httpStatusCode
	return state.exporter.enqueue(record, state.bytes)
}

// Export 业务作用：把调用方自行计时的完整跨度提交到同一受管队列，保留原采样决定。
// 参数说明：
// - record：完整的跨度事实。调用期间应保持属性数组不变，属性内容必须由宿主限定和脱敏。
// 返回：完整校验后的本地入队结局。无效身份、倒置时间或越界文字不会交付半条记录。
func (r SpanRecorder) Export(record SpanRecord) (SpanExportOutcome, error) {
	if r.state == nil || !record.Context.Valid() || record.EndUnixNano < record.StartUnixNano {
		return 0, ErrSpanInvalid
	}
	bytes, err := spanTextSize(record.Name, record.Kind, record.Attributes)
	if err != nil {
		return 0, err
	}
	if !record.Context.Sampled() {
		return SpanDroppedUnsampled, nil
	}
	record.Name = strings.Clone(record.Name)
	record.Attributes = cloneSpanAttributes(record.Attributes)
	return r.state.enqueue(record, bytes), nil
}

// spanTextSize 业务作用：以固定角色、UTF-8 及逐条和合计字节预算审查可进入导出内存的跨度。
// 参数说明：
// - name：业务声明的稳定操作名。
// - kind：该业务操作固定的跨度角色。
// - attributes：已经脱敏的独占属性输入。
// 返回：有效记录的文字字节数。无效声明不会进入队列或日志。
func spanTextSize(name string, kind SpanKind, attributes []SpanAttribute) (int, error) {
	if name == "" || len(name) > MaxSpanNameBytes || !utf8.ValidString(name) ||
		kind < SpanInternal || kind > SpanConsumer || len(attributes) > MaxSpanAttributes {
		return 0, ErrSpanInvalid
	}
	bytes := len(name)
	for _, attribute := range attributes {
		if attribute.Key == "" || len(attribute.Key) > MaxSpanAttributeBytes || len(attribute.Value) > MaxSpanAttributeBytes ||
			!utf8.ValidString(attribute.Key) || !utf8.ValidString(attribute.Value) {
			return 0, ErrSpanInvalid
		}
		bytes += len(attribute.Key) + len(attribute.Value)
		if bytes > MaxSpanRecordTextBytes {
			return 0, ErrSpanInvalid
		}
	}
	return bytes, nil
}

// cloneSpanAttributes 业务作用：冻结完整属性并独立保存其文字，避免队列持有请求的原始大缓冲区。
// 参数说明：
// - attributes：已校验范围与字符集的原属性。
// 返回：独立属性副本，无属性时返回 nil。
func cloneSpanAttributes(attributes []SpanAttribute) []SpanAttribute {
	if len(attributes) == 0 {
		return nil
	}
	result := make([]SpanAttribute, len(attributes))
	for index, attribute := range attributes {
		result[index] = SpanAttribute{
			Key:   strings.Clone(attribute.Key),
			Value: strings.Clone(attribute.Value),
		}
	}
	return result
}

// unixSpanNanos 业务作用：把实际墙钟转换成 OTLP 使用的无符号 UNIX 纳秒。
// 参数说明：
// - now：捕获的实际开始或结束时间。
// 返回：纪元之前返回零，上溢饱和到最大值。
func unixSpanNanos(now time.Time) uint64 {
	seconds := now.Unix()
	if seconds < 0 {
		return 0
	}
	nanos := uint64(now.Nanosecond())
	if uint64(seconds) > (math.MaxUint64-nanos)/uint64(time.Second) {
		return math.MaxUint64
	}
	return uint64(seconds)*uint64(time.Second) + nanos
}
