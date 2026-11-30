package napp

import (
	"cmp"
	"net/http"
	"net/netip"
	"slices"

	"nasa/naweb"
)

const HTTPServerInfoResource = "http_server_info"

// HTTPServerState 表示监听所属应用的统一生命周期。
type HTTPServerState uint8

const (
	HTTPServerStarting HTTPServerState = iota
	HTTPServerReady
	HTTPServerDraining
	HTTPServerClosed
	HTTPServerFailed
)

// String 返回可用于诊断和管理响应的稳定状态。
//
// 业务作用：只反映应用阶段，不访问监听器或任何就绪后端。
// 参数说明: 无。
// 返回：固定小写的生命周期名称，超出当前词表时为 unknown。
func (state HTTPServerState) String() string {
	switch state {
	case HTTPServerStarting:
		return "starting"
	case HTTPServerReady:
		return "ready"
	case HTTPServerDraining:
		return "draining"
	case HTTPServerClosed:
		return "closed"
	case HTTPServerFailed:
		return "failed"
	default:
		return "unknown"
	}
}

// HTTPServerRouteOrigin 标记已审核路由由业务或应用框架提供。
type HTTPServerRouteOrigin string

const (
	HTTPServerBusinessRoute HTTPServerRouteOrigin = "business"
	HTTPServerRuntimeRoute  HTTPServerRouteOrigin = "runtime"
)

// HTTPServerRouteInfo 保存相对于监听上下文前缀的声明。
type HTTPServerRouteInfo struct {
	naweb.AuthorizedRouteInfo
	Origin HTTPServerRouteOrigin
}

// HTTPServerSnapshot 返回已绑定身份和一次应用生命周期观察。
type HTTPServerSnapshot struct {
	Address     netip.AddrPort
	ContextPath string
	State       HTTPServerState
	Routes      []HTTPServerRouteInfo
	Metrics     HTTPServerMetricsSnapshot
}

// HTTPServerInfo 只读观察本应用发布的监听身份。
type HTTPServerInfo interface {
	// Snapshot 业务作用：成组读取实际地址、固定清单与当前应用阶段，持有者不会延长监听或执行业务的生命周期。
	// 参数说明: 无。
	// 返回：包含独立清单的快照；历史地址在应用关闭后仍可读取。
	Snapshot() HTTPServerSnapshot
}

type httpServerInfo struct {
	address        netip.AddrPort
	contextPath    string
	discoveryOwner string
	routes         []HTTPServerRouteInfo
	gate           *Gate
	counters       *httpServerCounters
}

// Snapshot 交付已经发布的独立监听元数据。
//
// 业务作用：保留实际绑定事实和只读目录；调用方对返回结果的修改不影响当前或以后观察。
// 参数说明: 无。
// 返回：已关闭后仍含历史绑定身份，状态只表达共享生命周期。
func (info *httpServerInfo) Snapshot() HTTPServerSnapshot {
	return HTTPServerSnapshot{
		Address:     info.address,
		ContextPath: info.contextPath,
		State:       info.gate.httpServerState(),
		Routes:      slices.Clone(info.routes),
		Metrics:     info.counters.snapshot(),
	}
}

// httpServerState 读取同一共享门禁已经确认的生命周期。
//
// 业务作用：准入撤销即进入排干，只有全部应用资源与日志退出后才发布终态。
// 参数说明: 无。
// 返回：唯一当前阶段，不发起依赖复验或授予下次请求的准入。
func (gate *Gate) httpServerState() HTTPServerState {
	gate.mu.RLock()
	defer gate.mu.RUnlock()
	if gate.closed {
		if terminal := gate.terminal.Load(); terminal != 0 {
			return HTTPServerState(terminal)
		}
		return HTTPServerDraining
	}
	if gate.open {
		return HTTPServerReady
	}
	return HTTPServerStarting
}

// serverRouteManifest 从实际授权资源提取已经装配的声明。
//
// 业务作用：监听清单采用同一业务目录和原探针配置，避免另外登记会漂移的路由信息。
// 参数说明: 无。
// 返回：按路径、方法和操作排序的元数据；其它 HTTP 处理器只发布实际绑定身份。
func (route managedAuthorizationRoute) serverRouteManifest() []HTTPServerRouteInfo {
	owner := route.owner
	if owner == nil {
		return nil
	}
	endpoint := owner.endpoint.Load()
	if endpoint == nil {
		return nil
	}
	business := endpoint.catalog.RouteInfo()
	manifest := make([]HTTPServerRouteInfo, 0, len(business)+3)
	for _, metadata := range business {
		manifest = append(manifest, HTTPServerRouteInfo{
			AuthorizedRouteInfo: metadata,
			Origin:              HTTPServerBusinessRoute,
		})
	}
	if owner.governance != nil && owner.governance.health {
		for _, path := range []string{"/healthz", "/readyz"} {
			manifest = append(manifest, HTTPServerRouteInfo{
				AuthorizedRouteInfo: naweb.AuthorizedRouteInfo{
					Method:        http.MethodGet,
					Path:          path,
					SuccessStatus: http.StatusOK,
				},
				Origin: HTTPServerRuntimeRoute,
			})
		}
	}
	if owner.options.DiscoveryEligibilityOwner != "" {
		manifest = append(manifest, HTTPServerRouteInfo{
			AuthorizedRouteInfo: naweb.AuthorizedRouteInfo{
				Method:        http.MethodGet,
				Path:          httpDiscoveryEligibilityTemplate,
				SuccessStatus: http.StatusOK,
			},
			Origin: HTTPServerRuntimeRoute,
		})
	}
	slices.SortFunc(manifest, func(left, right HTTPServerRouteInfo) int {
		return cmp.Or(
			cmp.Compare(left.Path, right.Path),
			cmp.Compare(left.Method, right.Method),
			cmp.Compare(left.OperationID, right.OperationID),
		)
	})
	return manifest
}
