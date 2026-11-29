package nafka

import (
	"context"
	"errors"
	"slices"

	"nasa/natelemetry"
)

var (
	ErrTraceDuplicate = errors.New("Kafka record has duplicate traceparent headers")
	ErrTraceMalformed = errors.New("Kafka record has malformed traceparent")
)

type consumerTraceMetrics struct {
	duplicate uint64
	malformed uint64
}

const maxKafkaTraceLinks = 128

type kafkaTraceLinksKey struct{}

// KafkaTraceLinks 保存批回调的有限上游链接，顺序与本次实际输入一致。
type KafkaTraceLinks struct {
	Contexts []natelemetry.TraceContext
	Omitted  int
}

// KafkaTraceLinksFromContext 业务作用：让批处理者或遥测适配器读取当前回调的独立上游关系。
// 参数说明：
// - ctx：该次业务回调范围。
// 返回：独立副本，最多 128 个不同的有效上下文，及超额而未保留的输入次数。单条回调或缺少批上下文时为空。
func KafkaTraceLinksFromContext(ctx context.Context) KafkaTraceLinks {
	if ctx == nil {
		return KafkaTraceLinks{}
	}
	links, _ := ctx.Value(kafkaTraceLinksKey{}).(KafkaTraceLinks)
	links.Contexts = slices.Clone(links.Contexts)
	return links
}

// ExtractTraceContext 业务作用：从 Kafka 原始头读取唯一的 W3C 传播身份，保留线路大小写规则。
// 参数说明：
// - headers：有序的原始 Kafka 头，允许存在同名字段或空值。
// 返回：有效上游上下文；字段缺席时返回零值和 nil，重复字段或无效值只影响追踪。
func ExtractTraceContext(headers []Header) (natelemetry.TraceContext, error) {
	var value []byte
	present := false
	for _, header := range headers {
		if header.Name != HeaderTraceparent {
			continue
		}
		if present {
			return natelemetry.TraceContext{}, ErrTraceDuplicate
		}
		present = true
		value = header.Value
	}
	if !present {
		return natelemetry.TraceContext{}, nil
	}
	if len(value) == natelemetry.TraceparentBytes {
		if trace, ok := natelemetry.ParseTraceparent(string(value)); ok {
			return trace, nil
		}
	}
	return natelemetry.TraceContext{}, ErrTraceMalformed
}

// TraceContext 业务作用：让当前记录的业务处理者读取实际入站父上下文。
// 参数说明: 无。
// 返回：原文携带的上下文或有限解析结果。回调内发起下游调用时使用回调 context。
func (r ConsumerRecord) TraceContext() (natelemetry.TraceContext, error) {
	return ExtractTraceContext(r.Headers)
}

// observeConsumerTrace 业务作用：对已准入尝试的原文观察无效追踪头。
// 参数说明：
// - record：已经取得当前尝试责任的记录。
// 返回：有效父上下文或零值；解析失败只累计固定原因，不阻断处理和确认。
func (s *consumerState) observeConsumerTrace(record ConsumerRecord) natelemetry.TraceContext {
	parent, err := record.TraceContext()
	if err == nil {
		return parent
	}
	s.mu.Lock()
	if err == ErrTraceDuplicate {
		incrementKafkaMetric(&s.traceMetrics.duplicate)
	} else {
		incrementKafkaMetric(&s.traceMetrics.malformed)
	}
	s.mu.Unlock()
	return parent
}

// observeBatchConsumerTrace 业务作用：按实际批输入保留父链接和非法观测，避免首条消息代表整批。
// 参数说明：
// - records：已经取得本次执行责任的非空、同分区原文批，顺序为实际交付顺序。
// 返回：仅有一条记录时使用其父节点，多条使用独立根及有界链接，不同完整 flags 视为不同链接。
func (s *consumerState) observeBatchConsumerTrace(records []ConsumerRecord) (natelemetry.TraceContext, KafkaTraceLinks) {
	if len(records) == 1 {
		return s.observeConsumerTrace(records[0]), KafkaTraceLinks{}
	}
	var links KafkaTraceLinks
	for _, record := range records {
		parent := s.observeConsumerTrace(record)
		if !parent.Valid() || slices.Contains(links.Contexts, parent) {
			continue
		}
		if len(links.Contexts) == maxKafkaTraceLinks {
			links.Omitted++
			continue
		}
		links.Contexts = append(links.Contexts, parent)
	}
	return natelemetry.TraceContext{}, links
}

// startConsumerTrace 业务作用：在已经取得真实执行责任后建立当前回调的出站链路。
// 参数说明：
// - ctx：保留现有取消和分配期限的本次尝试范围。
// - parent：单条输入的有效父上下文，缺失时使用零值。
// - links：多条输入的有限父链接，单条输入为空。
// 返回：具有独立跨度身份的派生范围，以及由调用者在回调退出时结束的可选跨度。
func (s *consumerState) startConsumerTrace(ctx context.Context, parent natelemetry.TraceContext, links KafkaTraceLinks) (context.Context, *natelemetry.Span) {
	// 嵌套派发由自己的原文决定父关系，不能继承外层批的链接。
	if len(links.Contexts) != 0 || ctx.Value(kafkaTraceLinksKey{}) != nil {
		ctx = context.WithValue(ctx, kafkaTraceLinksKey{}, links)
	}
	recorder := s.config.SpanRecorder
	if recorder == (natelemetry.SpanRecorder{}) {
		recorder, _ = natelemetry.SpanRecorderFromContext(ctx)
	} else {
		ctx = natelemetry.WithSpanRecorder(ctx, recorder)
	}
	if recorder != (natelemetry.SpanRecorder{}) {
		options := natelemetry.SpanOptions{
			Name: "Kafka consume",
			Kind: natelemetry.SpanConsumer,
		}
		var span *natelemetry.Span
		var err error
		if parent.Valid() {
			span, err = recorder.Start(parent, options)
		} else {
			span, err = recorder.StartRoot(options)
		}
		if err == nil {
			return natelemetry.WithTraceContext(ctx, span.Context()), span
		}
	}
	if parent.Valid() {
		child, _ := parent.Child(natelemetry.RandomSpanID())
		return natelemetry.WithTraceContext(ctx, child), nil
	}
	// 原文没有有效父节点时建立独立根，避免分派调用者的链路被误记为消息来源。
	return natelemetry.WithTraceContext(ctx, natelemetry.NewRoot(false)), nil
}
