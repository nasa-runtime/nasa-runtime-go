package napp

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"unicode/utf8"
)

const httpDiscoveryEligibilityPrefix = "/discovery/eligible"
const httpDiscoveryEligibilityTemplate = httpDiscoveryEligibilityPrefix + "/{registration}"

var ErrHTTPDiscoveryRoute = errors.New("napp: reserved HTTP discovery eligibility path")

type applicationHTTPDiscovery struct {
	source   *DiscoveryEligibility
	business http.Handler
}

// discoveryEligibility 取得授权组件直接依赖的同应用资格目录。
//
// 业务作用：拒绝借来的错误应用或同名替代目录，避免让它决定此监听的接流资格。
// 参数说明:
//   - ctx：本次原应用准备期限。
//   - scope：当前授权组件的依赖作用域。
//   - owner：启动期冻结的发现 owner。
//
// 返回：可持续读取的本应用只读证据或原资源错误；不获取远端客户端。
func (o *authorizationComponent) discoveryEligibility(ctx context.Context, scope *Scope, owner string) (*DiscoveryEligibility, error) {
	handle, err := Lookup[*DiscoveryEligibility](scope, owner, DiscoveryEligibilityResource)
	if err != nil {
		return nil, err
	}
	var result *DiscoveryEligibility
	err = handle.Use(ctx, func(source *DiscoveryEligibility) error {
		if source == nil || source.app != o.app.Load() || source.owner != owner {
			// 只有原应用当前声明的发现依赖可以决定该资格模板。
			return ErrDiscoveryEligibility
		}
		result = source
		return nil
	})
	return result, err
}

// ServeHTTP 将资格探针和原业务路由交给各自的处理边界。
//
// 业务作用：以空正文观察原本地资格，查询不借用业务身份或访问注册中心。
// 参数说明:
//   - output：当前实际 HTTP 响应出口。
//   - request：同一监听已接受的请求，路径保持其线上转义。
//
// 返回：探针给出 200、503、405 或无效路径 400；其余请求继续原业务链。
func (probe applicationHTTPDiscovery) ServeHTTP(output http.ResponseWriter, request *http.Request) {
	segment, matched := discoveryEligibilityParameter(request.URL.EscapedPath())
	if !matched {
		probe.business.ServeHTTP(output, request)
		return
	}
	if request.Method != http.MethodGet && request.Method != http.MethodHead {
		output.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	registration, err := url.PathUnescape(segment)
	if err != nil || !utf8.ValidString(registration) {
		output.Header().Set("Content-Type", "text/plain; charset=utf-8")
		output.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(output, "Invalid URL: Invalid UTF-8 in `registration`")
		return
	}
	if !probe.source.Qualified(registration) {
		// 目标缺席、原应用已撤权或关键本地依赖过期均无发布资格，响应不泄露是哪条证据失效。
		output.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	output.WriteHeader(http.StatusOK)
}

// discoveryEligibilityParameter 识别资格探针的唯一线上路径形状。
//
// 业务作用：只有固定路径前缀后的单个原始段进入资格查询，防止邻接路径绕过授权。
// 参数说明:
//   - path：已去除应用挂载前缀的转义请求路径。
//
// 返回：未解码注册段及是否匹配。
func discoveryEligibilityParameter(path string) (string, bool) {
	segment, matched := strings.CutPrefix(path, httpDiscoveryEligibilityPrefix+"/")
	return segment, matched && segment != "" && !strings.Contains(segment, "/")
}

// intersectsDiscoveryEligibility 检查业务模板是否占用资格探针保留的路径前缀。
//
// 业务作用：在原端口绑定和目录发布前拒绝可抢占资格探针的具体或参数模板。
// 参数说明:
//   - path：同一授权目录中冻结的相对业务模板。
//
// 返回：模板可能匹配保留前缀或其后代时为 true。
func intersectsDiscoveryEligibility(path string) bool {
	segments := strings.Split(strings.TrimPrefix(path, "/"), "/")
	for index, expected := range [...]string{"discovery", "eligible"} {
		if index >= len(segments) {
			return false
		}
		segment := segments[index]
		if strings.HasPrefix(segment, "{*") {
			return true
		}
		if segment != expected && !strings.ContainsAny(segment, "{}") {
			return false
		}
	}
	return true
}
