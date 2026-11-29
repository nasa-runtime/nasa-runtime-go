package naweb

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"nasa/nalog"
	oauth "nasa/nauth-oauth"
)

const MaxAuthorizationHeaderBytes = oauth.MaxTokenBytes + 7

var ErrAuthenticationInvalid = errors.New("naweb: invalid bearer authenticator")
var authenticationPlanFault nalog.EventGate
var authenticationWriteFault nalog.EventGate

// BearerAuthenticator 固定原RS256校验器或显式可信provider，缺席凭据不授予身份，无效凭据不能降级为匿名。
type BearerAuthenticator struct {
	state *bearerState
}

type bearerState struct {
	verifier oauth.Verifier
	provider *bearerProviderState
	verified atomic.Uint64
	absent   atomic.Uint64
	rejected atomic.Uint64
	faults   [3]nalog.EventGate
}

type AuthenticationSnapshot struct {
	Verified         uint64
	Absent           uint64
	Rejected         uint64
	ProviderInFlight int64
}

// NewBearerAuthenticator 业务作用：在HTTP装配前固定原RS256校验器与信任域，拒绝隐式空认证器。
// 参数说明：
// - verifier：完整静态或动态校验器，nil、零值或当前来源失效均拒绝，不取得轮换或关闭权。
// 返回：可复用的认证器；只读取已有来源，不验签、不拉取新钥、不安装全局中间件。
func NewBearerAuthenticator(verifier *oauth.Verifier) (authenticator *BearerAuthenticator, err error) {
	defer func() {
		observeAuthenticationPlan(err)
	}()
	if verifier == nil {
		return nil, ErrAuthenticationInvalid
	}
	original := *verifier
	if err := original.Validate(); err != nil {
		return nil, err
	}
	return &BearerAuthenticator{state: &bearerState{verifier: original}}, nil
}

// observeAuthenticationPlan 业务作用：对具体校验器与显式provider装配共用有限声明诊断，不展开信任材料。
// 参数说明：
// - err：本次构造的固定结局，不执行其Error或错误链方法。
// 返回：拒绝WARN、恢复及完整准备INFO；不调用provider、不取得关闭权。
func observeAuthenticationPlan(err error) {
	if err != nil {
		if event := authenticationPlanFault.Failure(); event.Emit {
			webLogger.Warn("Bearer authenticator declaration rejected", "operation", "authentication_prepare", "suppressed", event.Suppressed, "event_sequence", event.Sequence)
		}
		return
	}
	if event := authenticationPlanFault.Recovery(); event.Emit {
		webLogger.Info("Bearer authenticator configuration accepted", "operation", "authentication_prepare_recovered", "suppressed", event.Suppressed, "event_sequence", event.Sequence)
	}
	webLogger.Info("Bearer authenticator prepared", "operation", "authentication_ready")
}

// Middleware 业务作用：向宿主显式提供先认证再进入后续链的包装，不以缺席凭据替代下游授权。
// 参数说明：
// - next：原后续链，不得为nil；匹配路由与404语义由宿主的安装位置决定。
// 返回：固定原认证域的handler；缺席原样继续，无效凭据401，取消时不启动新业务正文。
func (a *BearerAuthenticator) Middleware(next http.Handler) (http.Handler, error) {
	if a == nil || a.state == nil || isNilHandler(next) {
		return nil, ErrAuthenticationInvalid
	}
	state := a.state
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		request, ok := state.authenticate(writer, request, false)
		if !ok {
			return
		}
		if authenticationContextEnded(request.Context()) {
			writeAuthorizationProblem(writer, http.StatusServiceUnavailable)
			return
		}
		next.ServeHTTP(writer, request)
	}), nil
}

// authenticate 业务作用：对唯一有界Bearer凭据执行完整验签，只有成功后才发布已验证主体。
// 参数说明：
// - writer：认证拒绝的固定响应出口。
// - request：原HTTP请求，不读取正文或信任其它身份头。
// - required：已审计路由是否要求本次请求必须提供 Bearer 凭据。
// 返回：允许缺席或成功验证时交付原或含已验证主体的请求；必要凭据缺席或无效时发布401。
func (s *bearerState) authenticate(writer http.ResponseWriter, request *http.Request, required bool) (*http.Request, bool) {
	token, present, err := bearerToken(request.Header)
	if err != nil {
		s.reject(writer, request.Context(), 0)
		return nil, false
	}
	if !present {
		incrementAuthorization(&s.absent)
		if required {
			// 必须来自本次 Bearer 验证的路由不能以缺席请求进入原授权链。
			s.reject(writer, request.Context(), 2)
			return nil, false
		}
		return request, true
	}
	if authenticationContextEnded(request.Context()) {
		writeAuthorizationProblem(writer, http.StatusServiceUnavailable)
		return nil, false
	}
	ctx := request.Context()
	checkedAt := time.Now()
	var verified *oauth.VerifiedToken
	if s.provider != nil {
		verified, err = s.provider.verify(ctx, token, checkedAt)
		if authenticationContextEnded(ctx) {
			writeAuthorizationProblem(writer, http.StatusServiceUnavailable)
			return nil, false
		}
		if err == nil {
			// provider及其真实资源日志退出后才复验原输入、原时刻与交付资格，旧事实不能直接成为本次主体。
			err = verified.CheckRequestBinding(token, checkedAt)
		}
	} else {
		verified, err = s.verifier.VerifyAccessToken(token, checkedAt)
	}
	if err != nil {
		s.reject(writer, request.Context(), 1)
		return nil, false
	}
	principal, err := verified.Principal()
	if err != nil {
		s.reject(writer, request.Context(), 1)
		return nil, false
	}
	// 只有同一原token的签名和访问策略全部成立才发布主体，解析成功或kid命中均不能越过该门禁。
	ctx, err = ContextWithVerifiedPrincipal(ctx, principal)
	if err != nil {
		s.reject(writer, request.Context(), 1)
		return nil, false
	}
	for index := range s.faults {
		if event := s.faults[index].Recovery(); event.Emit {
			webLogger.InfoContext(ctx, "Bearer authentication subsequent token verified", "operation", "authentication_recovered", "category", index, "suppressed", event.Suppressed, "event_sequence", event.Sequence)
		}
	}
	if authenticationContextEnded(ctx) {
		writeAuthorizationProblem(writer, http.StatusServiceUnavailable)
		return nil, false
	}
	// 同步恢复观测也可能停顿；真正交给后续链前再次复验原结果，不能让日志延长token或公钥资格。
	if err := verified.CheckRequestBinding(token, checkedAt); err != nil {
		s.reject(writer, ctx, 1)
		return nil, false
	}
	if authenticationContextEnded(ctx) {
		writeAuthorizationProblem(writer, http.StatusServiceUnavailable)
		return nil, false
	}
	incrementAuthorization(&s.verified)
	return request.WithContext(ctx), true
}

// bearerToken 业务作用：拒绝多值、大小写别名歧义和非ASCII头，防止代理与服务选择不同凭据。
// 参数说明：
// - headers：原请求头集合，不读取或合并其它字段作为认证来源。
// 返回：完全缺席时present为false；唯一合法Bearer前缀及非空token为true，出现但非法时固定拒绝。
func bearerToken(headers http.Header) (string, bool, error) {
	var value string
	count, present := 0, false
	for name, values := range headers {
		if !strings.EqualFold(name, "Authorization") {
			continue
		}
		present = true
		for _, candidate := range values {
			count++
			if count != 1 || len(candidate) > MaxAuthorizationHeaderBytes {
				return "", true, ErrAuthenticationInvalid
			}
			value = candidate
		}
	}
	if !present {
		return "", false, nil
	}
	if count != 1 || len(value) < 7 {
		return "", true, ErrAuthenticationInvalid
	}
	// 原头只能使用可见ASCII及HTAB，不能让Unicode修整或控制分隔符改变凭据身份。
	for index := 0; index < len(value); index++ {
		char := value[index]
		if char >= 127 || char < 32 && char != '\t' {
			return "", true, ErrAuthenticationInvalid
		}
	}
	if !strings.EqualFold(value[:7], "bearer ") {
		return "", true, ErrAuthenticationInvalid
	}
	token := strings.TrimSpace(value[7:])
	if token == "" {
		return "", true, ErrAuthenticationInvalid
	}
	return token, true, nil
}

// reject 业务作用：先提交固定401与Bearer challenge，再按有限来源观察失败，不泄漏验签原因或凭据。
// 参数说明：
// - writer：当前响应出口。
// - ctx：原请求的显式任务关联，不输出context或身份材料。
// - category：零为头声明拒绝，一为凭据拒绝，二为必需凭据缺席。
// 返回：累计拒绝并限频WARN，响应或日志实际返回之前仍属于原HTTP调用责任。
func (s *bearerState) reject(writer http.ResponseWriter, ctx context.Context, category int) {
	incrementAuthorization(&s.rejected)
	challenge := `Bearer error="invalid_token"`
	body := []byte(`{"type":"about:blank","title":"Unauthorized","status":401,"code":"invalid_token"}`)
	if category == 2 {
		challenge = "Bearer"
		body = []byte(`{"type":"about:blank","title":"Unauthorized","status":401,"code":"auth_required"}`)
	}
	writer.Header().Set("WWW-Authenticate", challenge)
	writer.Header().Set("Content-Type", "application/problem+json")
	writer.WriteHeader(http.StatusUnauthorized)
	n, err := writer.Write(body)
	if err != nil || n != len(body) {
		if event := authenticationWriteFault.Failure(); event.Emit {
			webLogger.WarnContext(ctx, "Bearer authentication response write failed", "operation", "authentication_response", "suppressed", event.Suppressed, "event_sequence", event.Sequence)
		}
	} else if event := authenticationWriteFault.Recovery(); event.Emit {
		webLogger.InfoContext(ctx, "Bearer authentication subsequent response written", "operation", "authentication_response_recovered", "suppressed", event.Suppressed, "event_sequence", event.Sequence)
	}
	if event := s.faults[category].Failure(); event.Emit {
		webLogger.WarnContext(ctx, "Bearer authentication rejected", "operation", "authentication_rejected", "category", category, "suppressed", event.Suppressed, "event_sequence", event.Sequence)
	}
}

// Snapshot 业务作用：观察原认证域累计事实与provider实际占用，不按token、kid或主体创建标签或历史。
// 参数说明: 无。
// 返回：饱和累计Verified、Absent和Rejected及ProviderInFlight；分别读取，不构成跨请求事务，零值认证器拒绝。
func (a *BearerAuthenticator) Snapshot() (AuthenticationSnapshot, error) {
	if a == nil || a.state == nil {
		return AuthenticationSnapshot{}, ErrAuthenticationInvalid
	}
	state := a.state
	var providerInFlight int64
	if state.provider != nil {
		providerInFlight = state.provider.active.Load()
	}
	return AuthenticationSnapshot{
		Verified:         state.verified.Load(),
		Absent:           state.absent.Load(),
		Rejected:         state.rejected.Load(),
		ProviderInFlight: providerInFlight,
	}, nil
}

// String 业务作用：默认格式化不展开token策略、公钥来源或身份材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (a BearerAuthenticator) String() string {
	return "naweb.BearerAuthenticator"
}

// GoString 业务作用：详细格式化同样保持原信任材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (a BearerAuthenticator) GoString() string {
	return a.String()
}

// LogValue 业务作用：结构化日志不遍历原token策略或公钥材料。
// 参数说明: 无。
// 返回：固定摘要，不验签或访问网络。
func (a BearerAuthenticator) LogValue() slog.Value {
	return slog.StringValue(a.String())
}
