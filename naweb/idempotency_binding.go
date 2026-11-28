package naweb

import (
	"errors"
	"net/http"
	"sync/atomic"

	"nasa/naidempotency"
)

// ErrIdempotencyInstalled 表示一个 Web 运行态已经固定原默认存储。
var ErrIdempotencyInstalled = errors.New("naweb: HTTP idempotency store already installed")

// IdempotencyBinding 在原授权路由准备后只交付一次默认存储。零值可用于尚未装配的路由。
type IdempotencyBinding struct {
	layer atomic.Pointer[IdempotencyLayer]
}

// Install 业务作用：为同一组 Web 路由安装一次经过验证的默认幂等存储。
// 参数说明：
// - store：原应用提供且生命周期已受保护的存储。
// 返回：原本未装配时安装成功；重复与类型化空值拒绝，已有存储不被替换。
func (b *IdempotencyBinding) Install(store naidempotency.IdempotencyStore) error {
	if b == nil {
		return ErrIdempotencyLayer
	}
	layer, err := NewIdempotencyLayer(store)
	if err != nil {
		return err
	}
	// 应用只能选择一个默认存储，避免同一请求命名空间在启动交界被悄悄改绑。
	if !b.layer.CompareAndSwap(nil, layer) {
		return ErrIdempotencyInstalled
	}
	return nil
}

// wrap 业务作用：让已通过认证与授权的请求读取当前启动应用的幂等能力。
// 参数说明：
// - route：来自已经审查的路由方法、模板和加密声明。
// - routeID：原目录的稳定标识。
// - handler：原媒体与业务处理者。
// 返回：未安装时保持原行为，已安装时固定本次入口和路由范围。
func (b *IdempotencyBinding) wrap(route IdempotencyRoute, routeID string, handler http.Handler) http.Handler {
	contractValid := validIdempotencyRoute(route, routeID)
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		layer := b.layer.Load()
		if layer == nil || len(request.Header.Values("Idempotency-Key")) == 0 {
			handler.ServeHTTP(writer, request)
			return
		}
		if !contractValid {
			// 无法确定原路由契约时不能发出存储命令或交给替代路由执行。
			writeIdempotencyProblem(writer, http.StatusServiceUnavailable, "idempotency_route_contract_unavailable")
			return
		}
		serveIdempotent(layer.store, route, routeID, handler, writer, request)
	})
}
