package napp

import (
	"errors"
	"net/http"
)

const (
	httpLivenessPath  = "/healthz"
	httpReadinessPath = "/readyz"
)

var ErrHTTPHealthRoute = errors.New("napp: reserved HTTP health probe path")

type applicationHTTPHealth struct {
	app      *Application
	business http.Handler
}

// reservedHealthPath 检验已启用的框架探针是否拥有指定业务模板。
//
// 业务作用：同一监听中的探针地址必须独占所有方法，避免由业务路由改变就绪结果。
// 参数说明:
//   - path：原始静态路径。
//
// 返回：原路径正好是存活或就绪探针时为 true。
func reservedHealthPath(path string) bool {
	return path == httpLivenessPath || path == httpReadinessPath
}

// ServeHTTP 为已发布的应用入口提供只读存活和统一就绪观察。
//
// 业务作用：存活确认本进程可响应，就绪使用本应用当前准入证据，探针避开业务路由和认证。
// 参数说明:
//   - output：当前真实 HTTP 响应出口。
//   - request：宿主已经接收的原请求。
//
// 返回：探针以空响应给出 200、503 或 405；其它路径保持原业务链。
func (health applicationHTTPHealth) ServeHTTP(output http.ResponseWriter, request *http.Request) {
	path := request.URL.EscapedPath()
	if !reservedHealthPath(path) {
		health.business.ServeHTTP(output, request)
		return
	}
	if request.Method != http.MethodGet && request.Method != http.MethodHead {
		output.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if path == httpReadinessPath && !health.app.IsReady() {
		// 依赖陈旧或应用关闭后立即摘流，不把只读探针升级为远端恢复操作。
		output.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	output.WriteHeader(http.StatusOK)
}
