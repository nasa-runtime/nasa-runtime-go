package naweb

import (
	"net/http"
	"sync/atomic"
)

// wrap 装配原路由某个阶段的全部受检拦截器。
//
// 业务作用：响应按相反顺序返回，阶段外的保护链始终由原目录持有。
// 参数说明:
//   - stage：当前实际装配的安全阶段。
//   - route：原路由的固定方法、模板及安全声明。
//   - next：该阶段后同一路由原有的处理链。
//
// 返回：逆序套层后，按已审核的入站顺序执行的实际处理者。
func (plan routeInterceptors) wrap(stage InterceptorStage, route InterceptorRoute, next http.Handler) http.Handler {
	bindings := plan[stage]
	for index := len(bindings) - 1; index >= 0; index-- {
		entry := bindings[index]
		context := InterceptorContext{
			Route:          route,
			ID:             entry.binding.declaration.ID,
			Stage:          stage,
			Scope:          entry.scope,
			PathPrefix:     entry.prefix,
			EffectiveOrder: index,
		}
		next = entry.wrap(context, next)
	}
	return next
}

// wrap 向业务拦截器授予对同一原请求的一次继续权。
//
// 业务作用：克隆路由和头部视图以保护已审核事实；身份阶段不取得未验证正文；晚继续不能重入业务。
// 参数说明:
//   - current：已冻结的路由、阶段、范围和实际顺序。
//   - next：原请求只有当前 continuation 才可连接的下一处理链。
//
// 返回：保持静态授权、HTTP 连接和真实排干责任的同路由处理者。
func (entry plannedInterceptor) wrap(current InterceptorContext, next http.Handler) http.Handler {
	return http.HandlerFunc(func(output http.ResponseWriter, request *http.Request) {
		view := request.Clone(request.Context())
		if current.Stage == InterceptorAuth {
			view.Body, view.GetBody = http.NoBody, nil
		}
		var started atomic.Bool
		done := make(chan struct{})
		defer func() {
			// 回调正常返回、异常或退出后立即废止未使用的继续权，已开始调用保持真实排干责任。
			if !started.CompareAndSwap(false, true) {
				<-done
			}
		}()
		entry.binding.declaration.Handle(current, output, view, func(writer http.ResponseWriter) {
			if !started.CompareAndSwap(false, true) {
				return
			}
			defer close(done)
			// 回调可能因日志或依赖延迟越过原期限，此时禁止从原授权链取得新执行权。
			if writer == nil || authenticationContextEnded(request.Context()) {
				writeAuthorizationProblem(output, http.StatusServiceUnavailable)
				return
			}
			next.ServeHTTP(writer, request)
		})
	})
}
