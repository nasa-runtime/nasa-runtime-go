package napp

import (
	"net/http"
	"time"

	"nasa/naauthz"
	"nasa/naweb"
)

// HTTPGovernanceOptions 固定受管授权入口的整条 HTTP 治理链。
type HTTPGovernanceOptions struct {
	HealthProbes             bool
	Trace                    bool
	RequestBodyLimit         int64
	MappingReadinessCritical bool
	RequestDeadline          time.Duration
	LocalRateLimit           *LocalRateLimitOptions
	LoadShed                 *HTTPLoadShedOptions
	CORS                     *HTTPCORSOptions
	GzipMinimum              *uint16

	configuredUnmatched *naauthz.UnmatchedRoutePolicy
	policyContextPath   *string
}

type authorizationHTTPGovernance struct {
	health          bool
	trace           bool
	bodyLimit       int64
	mappingCritical bool
	deadline        *HTTPRequestBudget
	local           *LocalRateLimit
	load            *HTTPLoadShed
	cors            *HTTPCORS
	gzip            *uint16
}

// newAuthorizationHTTPGovernance 在授权目录进入准备前冻结全部治理配置。
//
// 业务作用：单个应用授权入口共享同一个容量和令牌状态，候选配置失效时不开放半条链。
// 参数说明:
//   - options：宿主显式选择的治理能力，nil 保持原授权入口。
//
// 返回：已冻结的治理状态或配置错误。构造不会启动监听、调用业务或检查 Redis。
func newAuthorizationHTTPGovernance(options *HTTPGovernanceOptions) (*authorizationHTTPGovernance, error) {
	if options == nil {
		return nil, nil
	}
	if options.RequestBodyLimit < 0 {
		return nil, naweb.ErrRequestBodyLimit
	}
	policy := &authorizationHTTPGovernance{
		health:          options.HealthProbes,
		trace:           options.Trace,
		bodyLimit:       options.RequestBodyLimit,
		mappingCritical: options.MappingReadinessCritical,
	}
	var err error
	if options.RequestDeadline != 0 {
		policy.deadline, err = NewHTTPRequestBudget(options.RequestDeadline)
		if err != nil {
			return nil, err
		}
	}
	if options.LocalRateLimit != nil {
		policy.local, err = NewLocalRateLimit(*options.LocalRateLimit)
		if err != nil {
			return nil, err
		}
	}
	if options.LoadShed != nil {
		policy.load, err = NewHTTPLoadShed(*options.LoadShed)
		if err != nil {
			return nil, err
		}
	}
	if options.CORS != nil {
		policy.cors, err = NewHTTPCORS(*options.CORS)
		if err != nil {
			return nil, err
		}
	}
	if options.GzipMinimum != nil {
		minimum := *options.GzipMinimum
		policy.gzip = &minimum
	}
	return policy, nil
}

// bind 将已审核的授权入口装进同一个请求、响应和应用责任边界。
//
// 业务作用：预检在认证之前短路，客户端令牌在全局并发之前裁决，期限覆盖实际授权和 HTTP 响应。
// 参数说明:
//   - catalog：原应用已核对完整覆盖合同的授权目录。
//   - entry：原授权和框架探针组成的实际入口。
//
// 返回：固定内外层的 HTTP 入口；准备失败时不发布候选处理链。
func (policy *authorizationHTTPGovernance) bind(catalog *naweb.AuthorizedHandler, entry http.Handler) (http.Handler, error) {
	if policy == nil {
		return entry, nil
	}
	if policy.bodyLimit != 0 {
		bounded, err := naweb.WithRequestBodyLimit(policy.bodyLimit, entry)
		if err != nil {
			return nil, err
		}
		entry = bounded
	}
	if policy.trace {
		// 只观察通过外层请求治理的处理，预检和过载等早期响应保留原裁决。
		traced, err := catalog.TraceTraffic(entry)
		if err != nil {
			return nil, err
		}
		entry = traced
	}
	var chain []func(http.Handler) (http.Handler, error)
	// 从业务向外构建，先拒绝的外层不会写内层配额、密码状态或请求正文。
	if policy.load != nil {
		chain = append(chain, policy.load.Middleware)
	}
	if policy.local != nil {
		chain = append(chain, policy.local.Middleware)
	}
	if policy.deadline != nil {
		chain = append(chain, policy.deadline.Middleware)
	}
	chain = append(chain, HTTPPanicBoundary, APISecurityHeaders)
	if policy.gzip != nil {
		chain = append(chain, func(next http.Handler) (http.Handler, error) {
			return HTTPGzip(*policy.gzip, next)
		})
	}
	if policy.cors != nil {
		chain = append(chain, policy.cors.Middleware)
	}
	chain = append(chain, HTTPRequestID)
	next := entry
	for _, wrap := range chain {
		entry, err := wrap(next)
		if err != nil {
			return nil, err
		}
		next = entry
	}
	// 使用同一受检目录产生路由模板，预检与早期拒绝也沿原服务端追踪传播。
	return catalog.TraceIngress(next)
}
