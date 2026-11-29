package nafka

import (
	"context"
	"errors"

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

// startConsumerTrace 业务作用：在已经取得真实执行责任后建立当前回调的出站链路。
// 参数说明：
// - ctx：保留现有取消和分配期限的本次尝试范围。
// - parent：当前原文的有效父上下文，缺失时使用零值。
// 返回：具有独立跨度身份的派生范围，以及由调用者在回调退出时结束的可选跨度。
func (s *consumerState) startConsumerTrace(ctx context.Context, parent natelemetry.TraceContext) (context.Context, *natelemetry.Span) {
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
