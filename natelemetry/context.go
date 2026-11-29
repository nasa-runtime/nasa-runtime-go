package natelemetry

import "context"

type traceContextKey struct{}

// WithTraceContext 业务作用：在当前 Go 请求或消息范围内显式发布链路上下文，子任务沿传入的 context 继承。
// 参数说明：
// - ctx：非 nil 的父调用范围，保留原截止时间、取消及其余值。
// - trace：继承、派生或新建的传播上下文。零值在当前分支显式停止传播。
// 返回：包含独立传播值的派生 context，同级范围及父范围的链路身份不随绑定改变。
func WithTraceContext(ctx context.Context, trace TraceContext) context.Context {
	return context.WithValue(ctx, traceContextKey{}, trace)
}

// FromContext 业务作用：在出站调用中取得当前显式范围的链路身份，避免在并发请求之间串用采样状态。
// 参数说明：
// - ctx：当前业务调用收到的上下文。
// 返回：最近一次绑定的有效传播值。缺失、空范围或已显式清除时返回 false。
func FromContext(ctx context.Context) (TraceContext, bool) {
	if ctx == nil {
		return TraceContext{}, false
	}
	trace, ok := ctx.Value(traceContextKey{}).(TraceContext)
	return trace, ok && trace.Valid()
}
