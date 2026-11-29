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
// - frozen：已经通过原声明校验的规范请求头。
// 返回：独立的发送头。上下文有效时框架 traceparent 优先且仍须满足原总预算；无上下文时保留业务声明。
func outboundTraceHeaders(ctx context.Context, frozen http.Header) (http.Header, error) {
	parent, ok := natelemetry.FromContext(ctx)
	if !ok {
		return frozen.Clone(), nil
	}
	// 下游收到的是本次客户端跨度，不能重用本服务入口的跨度身份或手写头。
	child, _ := parent.Child(natelemetry.RandomSpanID())
	prepared := maps.Clone(frozen)
	prepared.Set(natelemetry.TraceparentHeader, child.Traceparent())
	return freezeHeaders(prepared)
}
