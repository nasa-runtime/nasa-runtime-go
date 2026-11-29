package httpclient

import (
	"context"
	"maps"
	"net/http"

	"nasa/natelemetry"
)

// outboundTraceHeaders 业务作用：在普通 URL 与发现请求的共同发送路径上发布本次出站子跨度，不改写可复用的原请求。
// 参数说明：
// - ctx：可能携带原业务追踪上下文的实际调用范围。
// - method：原客户端已冻结的 HTTP 动作。
// - frozen：已经通过原声明校验的规范请求头。
// 返回：独立发送头及可选记录跨度。出站头与记录使用同一跨度身份，仍受原请求头总预算约束。
func outboundTraceHeaders(ctx context.Context, method string, frozen http.Header) (http.Header, *natelemetry.Span, error) {
	parent, ok := natelemetry.FromContext(ctx)
	if !ok {
		return frozen.Clone(), nil, nil
	}
	var span *natelemetry.Span
	if recorder, found := natelemetry.SpanRecorderFromContext(ctx); found {
		span, _ = recorder.Start(parent, natelemetry.SpanOptions{
			Name: "HTTP " + method,
			Kind: natelemetry.SpanClient,
		})
	}
	child := span.Context()
	// 下游收到的是本次客户端跨度，不能重用本服务入口的跨度身份或手写头。
	if !child.Valid() {
		child, _ = parent.Child(natelemetry.RandomSpanID())
	}
	prepared := maps.Clone(frozen)
	prepared.Set(natelemetry.TraceparentHeader, child.Traceparent())
	headers, err := freezeHeaders(prepared)
	return headers, span, err
}
