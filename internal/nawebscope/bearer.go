// Package nawebscope 传播应用拥有的 Web 调用责任。
package nawebscope

import "context"

type bearerConditionKey struct{}

// WithBearerCondition 保留请求所属应用的内部责任入口。
//
// 业务作用：使条件回调即使晚于 HTTP 返回也继续属于原应用及其依赖。
// 参数说明:
//   - ctx：已由应用接纳的请求上下文。
//   - retain：仅在原请求仍拥有责任时登记回调并返回释放函数。
//
// 返回：携带同一原应用责任入口的子上下文。
func WithBearerCondition(ctx context.Context, retain func() func()) context.Context {
	return context.WithValue(ctx, bearerConditionKey{}, retain)
}

// RetainBearerCondition 为即将执行的回调保留原应用责任。
//
// 业务作用：登记与实际回调退出对应的责任，拒绝由已退出的父请求产生新回调。
// 参数说明:
//   - ctx：本次条件使用的原请求上下文。
//
// 返回：应用环境返回释放函数及受理结果；独立 HTTP 入口保持自身并发门限。
func RetainBearerCondition(ctx context.Context) (func(), bool) {
	retain, found := ctx.Value(bearerConditionKey{}).(func() func())
	if !found {
		return nil, true
	}
	release := retain()
	return release, release != nil
}
