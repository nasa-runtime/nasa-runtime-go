package napp

import (
	"context"
	"net/http"
	"strconv"

	"nasa/nalog"
)

const MetricsHTTPResource = "metrics_http"

var metricsHTTPBindingFaults [2]nalog.EventGate

type MetricsHTTPBinding struct {
	state *metricsHTTPBindingState
}

type metricsHTTPBindingState struct {
	handle Handle[http.Handler]
}

// BindMetricsHTTP 业务作用：把可挂载的指标路由固定到原应用资源句柄，阻止请求脱离真实借用生命周期。
// 参数说明：
// - ctx：准备阶段的原预算，不得为空。
// - handle：经直接依赖查找的精确http.Handler句柄，不交付路由或来源关闭权。
// 返回：实现http.Handler的绑定；只核验当前借用资格，不执行请求、采集、监听或安装路由。
func BindMetricsHTTP(ctx context.Context, handle Handle[http.Handler]) (*MetricsHTTPBinding, error) {
	if ctx == nil {
		return nil, ErrResourceUseInvalid
	}
	if err := handle.Use(metricsBorrowContext{Context: ctx}, func(http.Handler) error {
		return nil
	}); err != nil {
		return nil, restoreMetricsFailure(err)
	}
	return &MetricsHTTPBinding{state: &metricsHTTPBindingState{handle: handle}}, nil
}

// ServeHTTP 业务作用：在原路由资源的真实借用内处理响应，使写入、defer和资源终态日志先于组件关闭。
// 参数说明：
// - writer：宿主管理的实际响应与连接期限。
// - request：原HTTP请求及context，不增加业务Gate或SQL作用域权限。
// 返回：原路由同步处理；未取得借用资格时固定503，HEAD无正文，同名新应用不能替代旧路由。
func (b *MetricsHTTPBinding) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	var handle Handle[http.Handler]
	if b != nil && b.state != nil {
		handle = b.state.handle
	}
	var ctx context.Context
	if request != nil {
		ctx = metricsBorrowContext{Context: request.Context()}
	}
	// 在context或响应接口执行宿主代码前固定原句柄；空值同样沿资源门禁记录拒绝。
	err := handle.Use(ctx, func(route http.Handler) error {
		route.ServeHTTP(writer, request)
		return nil
	})
	if err != nil {
		// 未获借用才发送拒绝；原路由的panic或Goexit保持原栈，不追加第二个响应。
		writeMetricsHTTPUnavailable(writer, request, handle.Identity())
	}
}

// Identity 业务作用：为路由请求和资源事件关联原应用身份，不授予名称解析或关闭权限。
// 参数说明: 无。
// 返回：绑定时的原ResourceIdentity，退役不换代；零值绑定返回空身份。
func (b *MetricsHTTPBinding) Identity() ResourceIdentity {
	if b == nil || b.state == nil {
		return ResourceIdentity{}
	}
	return b.state.handle.Identity()
}

// writeMetricsHTTPUnavailable 业务作用：借用被拒绝后交付固定协议响应，不展开来源错误或请求正文。
// 参数说明：
// - writer：宿主响应接口，实际写入及defer仍由调用栈负责。
// - request：用于HEAD与原任务日志关联，空请求按普通错误响应处理。
// - identity：已知原资源身份，零值表示没有可用绑定。
// 返回：固定503；短写、错误或异常只有固定诊断，不重试写入或接管监听器。
func writeMetricsHTTPUnavailable(writer http.ResponseWriter, request *http.Request, identity ResourceIdentity) {
	ctx := context.Background()
	head := false
	if request != nil {
		ctx, head = request.Context(), request.Method == http.MethodHead
	}
	normal := false
	defer func() {
		if !normal {
			observeMetricsHTTPWrite(ctx, identity, 1)
		}
	}()
	body := "metrics unavailable\n"
	writer.Header().Set("Content-Type", "text/plain; charset=utf-8")
	writer.Header().Set("Cache-Control", "no-store")
	writer.Header().Set("Content-Length", strconv.Itoa(len(body)))
	writer.WriteHeader(http.StatusServiceUnavailable)
	written := true
	if !head {
		n, err := writer.Write([]byte(body))
		if err != nil || n != len(body) {
			written = false
			observeMetricsHTTPWrite(ctx, identity, 0)
		}
	}
	if written {
		for category := range metricsHTTPBindingFaults {
			if event := metricsHTTPBindingFaults[category].Recovery(); event.Emit {
				applicationLogger.InfoContext(ctx, "Metrics route rejection response completed", "operation", "metrics_route_response_recovered", "owner_id", identity.ApplicationID, "resource_id", identity.ResourceID, "category", category, "suppressed", event.Suppressed, "event_sequence", event.Sequence)
			}
		}
	}
	normal = true
}

// observeMetricsHTTPWrite 业务作用：以固定来源记录尚未进入路由借用的拒绝响应失败，避免按输入扩展日志状态。
// 参数说明：
// - ctx：原请求任务关联，不记录路径或凭据。
// - identity：原资源的进程内关联身份。
// - category：固定写入失败或异常退出类别，不使用任意错误分类。
// 返回：限频ERROR；不调用外部错误方法，不在资源控制锁内执行日志I/O。
func observeMetricsHTTPWrite(ctx context.Context, identity ResourceIdentity, category int) {
	if event := metricsHTTPBindingFaults[category].Failure(); event.Emit {
		applicationLogger.ErrorContext(ctx, "Metrics route rejection response failed", "operation", "metrics_route_response_failed", "owner_id", identity.ApplicationID, "resource_owner_id", identity.ComponentID, "resource_id", identity.ResourceID, "category", category, "suppressed", event.Suppressed, "event_sequence", event.Sequence)
	}
}

// String 业务作用：默认格式化不展开原HTTP路由、资源或其指标来源。
// 参数说明: 无。
// 返回：固定类型摘要。
func (b MetricsHTTPBinding) String() string {
	return "napp.MetricsHTTPBinding"
}

// GoString 业务作用：详细格式化同样保持路由句柄私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (b MetricsHTTPBinding) GoString() string {
	return b.String()
}
