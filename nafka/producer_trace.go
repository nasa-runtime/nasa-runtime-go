package nafka

import (
	"context"

	"nasa/natelemetry"
)

// HeaderTraceparent 是 Kafka 线路使用的区分大小写的框架追踪头名称。
const HeaderTraceparent = "traceparent"

// producerTraceBytes 业务作用：在编码和准入前为本次传播使用原 Kafka 字节预算。
// 参数说明：
// - parent：本次调用显式传入的原有效链路，可为空。
// 返回：有链路时返回固定头名与协议值的全部字节数，无链路时返回零。
func producerTraceBytes(parent natelemetry.TraceContext) int {
	if !parent.Valid() {
		return 0
	}
	return len(HeaderTraceparent) + natelemetry.TraceparentBytes
}

// producerTrace 业务作用：为且仅为有上游上下文的正常发布派生独立 Kafka 写入跨度。
// 参数说明：
// - ctx：当前发布范围，用于取得可选的原应用记录器。
// - parent：准入检查已固定的有效上游链路。
// 返回：本次独立线路头及可选记录凭证。没有父链路时返回空值。
func producerTrace(ctx context.Context, parent natelemetry.TraceContext) (string, *natelemetry.Span) {
	if !parent.Valid() {
		return "", nil
	}
	if recorder, ok := natelemetry.SpanRecorderFromContext(ctx); ok {
		span, err := recorder.Start(parent, natelemetry.SpanOptions{
			Name: "Kafka publish",
			Kind: natelemetry.SpanProducer,
		})
		if err == nil {
			return span.Context().Traceparent(), span
		}
	}
	child, _ := parent.Child(natelemetry.RandomSpanID())
	return child.Traceparent(), nil
}
