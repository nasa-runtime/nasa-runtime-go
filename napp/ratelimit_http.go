package napp

import (
	"context"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/net/http/httpguts"
	"nasa/naweb"
)

const (
	MaxDistributedRateLimitWindow = 365 * 24 * time.Hour
	MaxQuotaHeaderBytes           = 8 << 10
)

// QuotaSubject 选择可审计的固定 HTTP 配额主体来源。
type QuotaSubject uint8

const (
	QuotaClientIP QuotaSubject = iota
	QuotaPrincipal
	QuotaTenant
	QuotaHeader
)

// MissingQuotaSubjectPolicy 决定声明的来源缺席时是否开放业务。
type MissingQuotaSubjectPolicy uint8

const (
	MissingQuotaSubjectAllow MissingQuotaSubjectPolicy = iota
	MissingQuotaSubjectDeny
)

// DistributedRateLimitOptions 绑定请求主体、可信代理链和共享配额。
type DistributedRateLimitOptions struct {
	Provider       RateLimitProvider
	Limit          uint32
	Window         time.Duration
	Subject        QuotaSubject
	Header         string
	TrustedProxies []netip.Prefix
	MaxProxyHops   int
	MissingSubject MissingQuotaSubjectPolicy
}

// DistributedRateLimit 实施已经冻结的 HTTP 共享配额合同。
type DistributedRateLimit struct {
	state *distributedRateLimitState
}

type distributedRateLimitState struct {
	provider     RateLimitProvider
	limit        uint32
	window       time.Duration
	subject      QuotaSubject
	header       string
	proxies      *naweb.ProxyPolicy
	missing      MissingQuotaSubjectPolicy
	allowed      atomic.Uint64
	denied       atomic.Uint64
	noSource     atomic.Uint64
	metricsOwner uint64
}

// DistributedRateLimitSnapshot 描述当前 HTTP 配额边界已记录的实际结果。
type DistributedRateLimitSnapshot struct {
	Allowed        uint64
	Denied         uint64
	MissingSubject uint64
}

// NewDistributedRateLimit 固定 HTTP 共享配额及其信任边界。
//
// 业务作用：在开放路由前拒绝不完整配额合同，防止错误声明在第一条请求才暴露。
// 参数说明:
//   - options：配额提供方、正数窗口、主体来源及缺席政策。
//
// 返回：配置有效时返回独立边界；无效来源或参数返回固定配置错误，不访问后端。
func NewDistributedRateLimit(options DistributedRateLimitOptions) (*DistributedRateLimit, error) {
	if nilResourceValue(options.Provider) || options.Limit == 0 || options.Window <= 0 || options.Window > MaxDistributedRateLimitWindow ||
		options.Subject > QuotaHeader || options.MissingSubject > MissingQuotaSubjectDeny {
		return nil, ErrRateLimitConfig
	}
	if options.Subject != QuotaClientIP && (len(options.TrustedProxies) != 0 || options.MaxProxyHops != 0) {
		return nil, ErrRateLimitConfig
	}
	if options.Subject == QuotaHeader {
		if len(options.Header) == 0 || len(options.Header) > 128 || !httpguts.ValidHeaderFieldName(options.Header) {
			return nil, ErrRateLimitConfig
		}
	} else if options.Header != "" {
		return nil, ErrRateLimitConfig
	}
	var proxies *naweb.ProxyPolicy
	if options.Subject == QuotaClientIP {
		hops := options.MaxProxyHops
		if hops == 0 {
			hops = naweb.MaxForwardedHops
		}
		var err error
		proxies, err = naweb.NewProxyPolicy(options.TrustedProxies, hops)
		if err != nil {
			return nil, ErrRateLimitConfig
		}
	}
	return &DistributedRateLimit{
		state: &distributedRateLimitState{
			provider: options.Provider,
			limit:    options.Limit,
			window:   options.Window,
			subject:  options.Subject,
			header:   strings.Clone(strings.ToLower(options.Header)),
			proxies:  proxies,
			missing:  options.MissingSubject,
		},
	}, nil
}

// Middleware 将固定配额门禁装配到实际 HTTP 业务入口。
//
// 业务作用：在正文和业务副作用之前计量，对身份主体依赖已经完成的外层验证。
// 参数说明:
//   - next：原下游业务入口。
//
// 返回：只有原配额允许且请求有效时进入业务；缺席、超额或原处理不可确认时按合同响应。
func (limit *DistributedRateLimit) Middleware(next http.Handler) (http.Handler, error) {
	if nilResourceValue(next) {
		return nil, ErrRateLimitConfig
	}
	admit, err := limit.RouteAdmission()
	if err != nil {
		return nil, err
	}
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if admit(writer, request) {
			next.ServeHTTP(writer, request)
		}
	}), nil
}

// RouteAdmission 固定当前共享配额供受管授权路由使用。
//
// 业务作用：将主体选择和配额裁决放在原授权之后且先于幂等、密码及业务正文。
// 参数说明: 无。
// 返回：用于 AuthorizedRoute.Admission 的同一固定能力；未初始化的边界返回配置错误。
func (limit *DistributedRateLimit) RouteAdmission() (naweb.RouteAdmission, error) {
	if limit == nil || limit.state == nil {
		return nil, ErrRateLimitConfig
	}
	return limit.state.admit, nil
}

// Snapshot 读取当前边界的固定计数。
//
// 业务作用：分别观察配额最终结果与缺席原因，不按主体分配采集序列。
// 参数说明: 无。
// 返回：独立累计值，不访问 Redis 或当前请求。
func (limit *DistributedRateLimit) Snapshot() DistributedRateLimitSnapshot {
	if limit == nil || limit.state == nil {
		return DistributedRateLimitSnapshot{}
	}
	return DistributedRateLimitSnapshot{
		Allowed:        limit.state.allowed.Load(),
		Denied:         limit.state.denied.Load(),
		MissingSubject: limit.state.noSource.Load(),
	}
}

// admit 从静态主体来源发出一次共享计量并裁决进入业务的资格。
//
// 业务作用：缺席不改用其它主体，原请求失效后即使后端返回放行也不执行下游。
// 参数说明:
//   - writer：固定 HTTP 拒绝出口。
//   - request：保留可信认证与真实连接元数据的原请求。
//
// 返回：本次资格成立时为真；拒绝时完成固定响应，任何分支都不读取原请求正文。
func (state *distributedRateLimitState) admit(writer http.ResponseWriter, request *http.Request) bool {
	ctx := request.Context()
	if quotaRequestEnded(ctx) {
		writeQuotaResponse(writer, http.StatusServiceUnavailable, "quota service unavailable")
		return false
	}
	subject, found := state.resolveSubject(request)
	if !found {
		// 缺失证明时只能服从当前路由的明确设置，不把客户端输入换成其它可绕过的标识。
		state.noSource.Add(1)
		if state.missing == MissingQuotaSubjectDeny {
			state.denied.Add(1)
			writeQuotaResponse(writer, http.StatusForbidden, "quota subject unavailable for this request")
			return false
		}
		if quotaRequestEnded(ctx) {
			writeQuotaResponse(writer, http.StatusServiceUnavailable, "quota service unavailable")
			return false
		}
		state.allowed.Add(1)
		return true
	}
	outcome, complete := state.check(ctx, subject)
	// 计量可能已经写入，等待结束只撤销业务资格，不重发、退款或让迟到的准入继续业务。
	if !complete || quotaRequestEnded(ctx) {
		writeQuotaResponse(writer, http.StatusServiceUnavailable, "quota service unavailable")
		return false
	}
	if outcome.Allowed {
		state.allowed.Add(1)
		return true
	}
	state.denied.Add(1)
	seconds := int64(outcome.RetryAfter / time.Second)
	if outcome.RetryAfter%time.Second > 0 {
		seconds++
	}
	writer.Header().Set("Retry-After", strconv.FormatInt(max(seconds, 1), 10))
	writeQuotaResponse(writer, http.StatusTooManyRequests, "rate limit exceeded")
	return false
}

// check 以原请求上下文同步等待真实提供方。
//
// 业务作用：即使自定义提供方异常退出，也不会开始业务或泄漏其内部材料。
// 参数说明:
//   - ctx：当前请求的原期限。
//   - subject：已验证、必要时已摘要的主体。
//
// 返回：正常调用返回配额结果及真，异常返回假，不执行重试。
func (state *distributedRateLimitState) check(ctx context.Context, subject string) (outcome RateLimitOutcome, complete bool) {
	defer func() {
		if !complete {
			_ = recover()
		}
	}()
	outcome = state.provider.Check(ctx, subject, state.limit, state.window)
	return outcome, true
}

// resolveSubject 只读取当前静态声明许可的 HTTP 信息。
//
// 业务作用：真实对端和代理信任由同一策略核实，身份与租户仅来自应用已验证主体。
// 参数说明:
//   - request：原 HTTP 请求，不读取正文。
//
// 返回：可用于共享计量的主体及存在标志；凭据来源只交付摘要。
func (state *distributedRateLimitState) resolveSubject(request *http.Request) (string, bool) {
	switch state.subject {
	case QuotaClientIP:
		identity, err := state.proxies.ClientIP(request)
		if err != nil {
			return "", false
		}
		return identity.String(), true
	case QuotaHeader:
		return quotaHeaderSubject(request.Header, state.header)
	default:
		principal, verified := naweb.VerifiedPrincipalFromContext(request.Context())
		if !verified {
			return "", false
		}
		if state.subject == QuotaPrincipal {
			return principal.AuthenticatedIdentity()
		}
		value, present := principal.Tenant()
		return value, present && strings.TrimSpace(value) != ""
	}
}

// quotaHeaderSubject 从唯一明确的凭据头派生局部摘要。
//
// 业务作用：拒绝重复、大小写别名冲突及不合法凭据，防止被计量主体与业务识别不一致。
// 参数说明:
//   - headers：实际 HTTP 请求头。
//   - name：已经校验并转成小写的静态头名。
//
// 返回：唯一可见 ASCII 值的固定用途摘要及真，其它情况返回无主体。
func quotaHeaderSubject(headers http.Header, name string) (string, bool) {
	var value string
	seen := false
	for key, values := range headers {
		if !strings.EqualFold(key, name) {
			continue
		}
		if seen || len(values) != 1 || len(values[0]) == 0 || len(values[0]) > MaxQuotaHeaderBytes {
			return "", false
		}
		seen, value = true, values[0]
	}
	if !seen {
		return "", false
	}
	for index := range len(value) {
		if value[index] < 32 || value[index] >= 127 {
			return "", false
		}
	}
	return rateLimitDigest("napp:quota:header", name, value), true
}

// quotaRequestEnded 复验本次业务的原请求期限。
//
// 业务作用：即使计时通知尚未调度，实际过期的请求也不能进入业务。
// 参数说明:
//   - ctx：当前 HTTP 请求携带的真实上下文。
//
// 返回：取消或实际越过截止时刻为真。
func quotaRequestEnded(ctx context.Context) bool {
	if ctx.Err() != nil {
		return true
	}
	deadline, set := ctx.Deadline()
	return set && !time.Now().Before(deadline)
}

// writeQuotaResponse 交付已收敛的配额错误。
//
// 业务作用：拒绝或故障响应携带固定描述，避免中间缓存将另一主体的配额结果重放。
// 参数说明:
//   - writer：原 HTTP 输出。
//   - status：确定的公开 HTTP 状态。
//   - body：调用方选择的固定描述。
//
// 返回：结束当前错误响应，不输出主体或后端错误信息。
func writeQuotaResponse(writer http.ResponseWriter, status int, body string) {
	writer.Header().Set("Cache-Control", "no-store")
	http.Error(writer, body, status)
}
