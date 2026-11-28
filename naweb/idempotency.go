package naweb

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"
	"unicode/utf8"

	"nasa/naauthz"
	"nasa/naidempotency"
	"nasa/nalog"
)

// ErrIdempotencyLayer 表示存储或路由合同无法装配成安全的 HTTP 幂等入口。
var ErrIdempotencyLayer = errors.New("naweb: invalid HTTP idempotency layer")

var idempotencyUnconfirmed nalog.EventGate

// IdempotencyRoute 固定 HTTP 方法、路由模板与正文是否经端点加密的明确声明。
type IdempotencyRoute struct {
	Method    string
	Pattern   string
	Encrypted bool
}

// IdempotencyLayer 在原认证之后协调有界 Web 请求、实际执行权及持久响应重放。
type IdempotencyLayer struct {
	store naidempotency.IdempotencyStore
}

// NewIdempotencyLayer 业务作用：为 HTTP 幂等冻结一个明确的同步存储，准备阶段不试占业务键。
// 参数说明：
// - store：宿主拥有且可供并行请求使用的原持久或内存存储。
// 返回：用于明确路由的准备态。缺失或类型化空存储拒绝，不试探后端或取得关闭权。
func NewIdempotencyLayer(store naidempotency.IdempotencyStore) (*IdempotencyLayer, error) {
	if missingIdempotencyStore(store) {
		return nil, ErrIdempotencyLayer
	}
	return &IdempotencyLayer{store: store}, nil
}

// missingIdempotencyStore 业务作用：在交付 HTTP 处理链前拒绝隐藏在接口内的空后端。
// 参数说明：
// - store：业务准备的存储。
// 返回：没有有效动态后端时为真，不访问后端或执行接口方法。
func missingIdempotencyStore(store naidempotency.IdempotencyStore) bool {
	if store == nil {
		return true
	}
	value := reflect.ValueOf(store)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

// Wrap 业务作用：将幂等门禁应用到已经确定协议和加密状态的单条业务路由。
// 参数说明：
// - route：真实匹配路由的 HTTP 方法、稳定模板和端点加密声明。
// - handler：原业务处理链，调用点须在可信认证和路由授权之后。
// 返回：可安装到原路由的 HTTP 处理者。非法合同拒绝，未发送幂等键的请求原样转交。
func (l *IdempotencyLayer) Wrap(route IdempotencyRoute, handler http.Handler) (http.Handler, error) {
	routeID := route.Method + " " + route.Pattern
	if l == nil || l.store == nil || isNilHandler(handler) || !validIdempotencyRoute(route, routeID) {
		return nil, ErrIdempotencyLayer
	}
	store := l.store
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serveIdempotent(store, route, routeID, handler, w, r)
	}), nil
}

// validIdempotencyRoute 业务作用：要求安装者明确给出稳定的路由合同，防止以任意请求 URI 推断业务重放范围。
// 参数说明：
// - route：待固定的原方法与挂载模板。
// - routeID：同一声明生成的完整方法和模板。
// 返回：方法为合法 token、模板为有界绝对路径并且文本无控制字节时为真。
func validIdempotencyRoute(route IdempotencyRoute, routeID string) bool {
	if route.Method == "" || len(routeID) > naauthz.MaxRouteIDBytes || !strings.HasPrefix(route.Pattern, "/") ||
		!utf8.ValidString(routeID) || strings.ContainsAny(route.Pattern, "\r\n\x00?#") {
		return false
	}
	for index := range route.Method {
		value := route.Method[index]
		if !(value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' || value >= '0' && value <= '9' ||
			strings.ContainsRune("!#$%&'*+-.^_`|~", rune(value))) {
			return false
		}
	}
	return true
}

// serveIdempotent 业务作用：只在已认证的请求、匹配路由与原后端共同授予首次权后执行一次业务。
// 参数说明：
// - store：原确定后端。
// - route：已固定的加密及方法声明。
// - routeID：固定方法和实际匹配模板。
// - handler：确切业务入口。
// - w：当前响应出口。
// - r：携带可信认证事实的原请求。
// 返回：原透传或确认结果。冲突、未知、拒绝及已重放都不能进入新业务。
func serveIdempotent(store naidempotency.IdempotencyStore, route IdempotencyRoute, routeID string,
	handler http.Handler, w http.ResponseWriter, r *http.Request) {
	values := r.Header.Values("Idempotency-Key")
	if len(values) == 0 {
		handler.ServeHTTP(w, r)
		return
	}
	if len(values) != 1 || !validIdempotencyKey(values[0]) {
		writeIdempotencyProblem(w, http.StatusBadRequest, "invalid_idempotency_key")
		return
	}
	if route.Method != r.Method || r.URL == nil {
		// 原路由合同无法确认时，不能把请求写入另一个处理器的幂等命名空间。
		writeIdempotencyProblem(w, http.StatusServiceUnavailable, "idempotency_route_contract_unavailable")
		return
	}
	if route.Encrypted {
		// 原加密响应不能向后继请求重放旧密文，先阻止占位和业务执行。
		writeIdempotencyProblem(w, http.StatusBadRequest, "idempotency_crypto_not_supported")
		return
	}
	principal, _ := VerifiedPrincipalFromContext(r.Context())
	identity, authenticated := principal.NamespacedIdentity()
	if !authenticated {
		writeIdempotencyProblem(w, http.StatusUnauthorized, "idempotency_identity_required")
		return
	}
	data, err := readIdempotencyRequest(r)
	if err != nil {
		writeIdempotencyProblem(w, http.StatusRequestEntityTooLarge, "idempotency_body_too_large")
		return
	}
	tenant, _ := principal.Tenant()
	key := naidempotency.IdempotencyKey{
		Tenant:    boundedIdempotencyNamespace(tenant, 128),
		Subject:   boundedIdempotencyNamespace(identity, 190),
		RouteID:   boundedIdempotencyNamespace(routeID, 190),
		ClientKey: values[0],
	}
	fingerprint := fingerprintIdempotentRequest(r, key.RouteID, data)
	lease, err := naidempotency.NewExecutionLease()
	if err != nil {
		writeIdempotencyProblem(w, http.StatusServiceUnavailable, "idempotency_store_unavailable")
		return
	}
	outcome, err := store.Begin(r.Context(), key, fingerprint, lease)
	if err != nil {
		// 后端拒绝或未知写入不授予业务执行权，禁止在客户端超时后绕过。
		writeIdempotencyProblem(w, http.StatusServiceUnavailable, "idempotency_store_unavailable")
		return
	}
	switch outcome.Kind {
	case naidempotency.FirstExecution:
		// 只有后端确认了首次占位才向业务开放，原请求体用同一份指纹输入恢复。
		r = r.Clone(r.Context())
		r.Body = io.NopCloser(bytes.NewReader(data))
		executeIdempotent(store, key, fingerprint, lease, handler, w, r)
	case naidempotency.Replay:
		writeIdempotencyReplay(w, outcome.Response)
	case naidempotency.ConcurrentInFlight:
		writeIdempotencyProblem(w, http.StatusConflict, "idempotency_in_flight")
	case naidempotency.FingerprintConflict:
		writeIdempotencyProblem(w, http.StatusUnprocessableEntity, "idempotency_key_reuse")
	default:
		writeIdempotencyProblem(w, http.StatusServiceUnavailable, "idempotency_store_unavailable")
	}
}

// executeIdempotent 业务作用：执行业务后仅在实际确认持久完成时交付可重放的原响应，未知结果保留原占位。
// 参数说明：
// - store：原占位所在的唯一存储。
// - key：原认证请求身份。
// - fingerprint：取得本次执行权的确定请求指纹。
// - lease：本次唯一执行租约。
// - handler：已经获得执行权的原业务处理。
// - w：当前实际响应出口。
// - r：带原预算与完整业务正文的请求。
// 返回：已确认时交付原受限响应。丢失租约或存储失败时输出固定裁决，任何分支都不自动撤销占位。
func executeIdempotent(store naidempotency.IdempotencyStore, key naidempotency.IdempotencyKey,
	fingerprint naidempotency.RequestFingerprint, lease naidempotency.ExecutionLease,
	handler http.Handler, w http.ResponseWriter, r *http.Request) {
	completed := false
	defer func() {
		// 业务可能已提交。即使请求取消或处理者异常退出，仍保留原占位供存储合同裁决。
		if !completed {
			if decision := idempotencyUnconfirmed.Failure(); decision.Emit {
				webLogger.Warn("HTTP idempotency reservation retained", "operation", "idempotency_unconfirmed",
					"suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
	}()
	if r.Context().Err() != nil {
		// 可能已持久占位，但上游已经取消，不能再启动业务副作用。
		writeIdempotencyProblem(w, http.StatusServiceUnavailable, "idempotency_store_unavailable")
		return
	}
	response := newIdempotencyResponse(w)
	handler.ServeHTTP(response, r)
	if response.status == 0 {
		response.WriteHeader(http.StatusOK)
	}
	if response.passthrough {
		return
	}
	if response.overflow {
		fixed := unstoreableIdempotencyResponse()
		confirmed, err := store.Complete(r.Context(), key, fingerprint, lease, fixed)
		completed = confirmed && err == nil
		writeIdempotencyReplay(w, fixed)
		return
	}
	// 原响应暂未发布。持久完成和实际租约复验成功后，才向客户端交付该响应。
	var err error
	completed, err = store.Complete(r.Context(), key, fingerprint, lease, response.projection())
	switch {
	case err != nil:
		completed = false
		writeIdempotencyProblem(w, http.StatusServiceUnavailable, "idempotency_completion_unavailable")
	case !completed:
		writeIdempotencyProblem(w, http.StatusConflict, "idempotency_lease_lost")
	default:
		response.publish()
	}
}
