package naweb

import "slices"

// AuthorizedRouteInfo 是已通过授权装配的业务端点只读元数据。
type AuthorizedRouteInfo struct {
	Method        string
	Path          string
	Consumes      string
	Produces      string
	OperationID   string
	SuccessStatus uint16
	Streaming     bool
	AuthRequired  bool
}

// RouteInfo 返回原授权目录已验证的全部业务端点。
//
// 业务作用：只交付固定方法、模板及声明，不能据此取得业务请求处理或配置访问权限。
// 参数说明: 无。
// 返回：独立元数据切片；零值处理器返回空集合。
func (h *AuthorizedHandler) RouteInfo() []AuthorizedRouteInfo {
	if h == nil || h.state == nil {
		return nil
	}
	return slices.Clone(h.state.routeInfo)
}
