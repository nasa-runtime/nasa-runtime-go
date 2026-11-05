package naweb

import (
	"errors"
	"log/slog"
	"mime"
	"net/http"
	"reflect"
	"strings"

	"nasa/nalog"
)

// ErrInvalidMediaType 表示允许的媒体类型声明无效，不能据此开放请求入口。
var ErrInvalidMediaType = errors.New("naweb: invalid consumed media type")

var consumesConfigFault nalog.EventGate
var consumesHandlerFault nalog.EventGate

type consumesPolicy struct {
	mediaType string
	params    map[string]string
	logger    *slog.Logger
	faults    [5]nalog.EventGate
}

// ConsumesMiddleware 业务作用：在路由装配期间编译请求媒体类型门禁，保持兼容的直接构造入口。
// 参数说明：
// - contentType：最多 4096 字节的具体媒体类型及必需参数，不支持通配类型。
// 返回：已冻结的中间件；非法配置记录分类 ERROR 并 panic，需接收错误时使用 TryConsumesMiddleware。
func ConsumesMiddleware(contentType string) func(http.Handler) http.Handler {
	middleware, err := TryConsumesMiddleware(contentType)
	if err != nil {
		panic(err)
	}
	return middleware
}

// TryConsumesMiddleware 业务作用：完整校验媒体类型后建立有界的请求拒绝与恢复观察，不在请求期间解析配置。
// 参数说明：
// - contentType：具体类型与子类型；声明参数为必需条件，charset 值忽略大小写，其它参数精确比较。
// 返回：有效中间件或 ErrInvalidMediaType；未知配置不会形成放行入口，返回的中间件不接受 nil handler。
func TryConsumesMiddleware(contentType string) (func(http.Handler) http.Handler, error) {
	var mediaType string
	var params map[string]string
	var err error
	if len(contentType) == 0 || len(contentType) > 4096 {
		err = ErrInvalidMediaType
	} else {
		mediaType, params, err = mime.ParseMediaType(contentType)
	}
	if err != nil || strings.Count(mediaType, "/") != 1 || strings.Contains(mediaType, "*") {
		// 没有有效声明时不构造中间件，避免错误配置演变为任意请求都能通过的空前缀。
		if decision := consumesConfigFault.Failure(); decision.Emit {
			webLogger.Error("request media policy rejected", "operation", "consumes_config", "reason", "invalid_media_type", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return nil, ErrInvalidMediaType
	}
	policy := &consumesPolicy{
		mediaType: mediaType,
		params:    params,
		logger:    webLogger.With("runtime", "consumes", "owner_id", webSequence.Add(1)),
	}
	if decision := consumesConfigFault.Recovery(); decision.Emit {
		policy.logger.Info("request media configuration recovered", "operation", "consumes_config", "result", "valid_configuration", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	policy.logger.Info("request media policy prepared", "operation", "consumes_prepare", "required_parameters", len(params))
	return func(next http.Handler) http.Handler {
		if isNilHandler(next) {
			// 缺少业务处理者不能在收到请求后才暴露空调用，装配期间立即拒绝。
			if decision := consumesHandlerFault.Failure(); decision.Emit {
				policy.logger.Error("request media handler absent", "operation", "consumes_config", "reason", "handler_missing", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
			panic("naweb: consumed media policy requires a handler")
		}
		if decision := consumesHandlerFault.Recovery(); decision.Emit {
			policy.logger.Info("request media handler configured", "operation", "consumes_config", "result", "handler_available", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			index, reason := policy.check(req.Header.Values("Content-Type"))
			if index >= 0 {
				// 先提交拒绝响应，后观察事件；日志延迟不能使不符合声明的请求进入正文。
				http.Error(w, "unsupported media type", http.StatusUnsupportedMediaType)
				if decision := policy.faults[index].Failure(); decision.Emit {
					policy.logger.Warn("request media type rejected", "operation", "consumes_reject", "reason", reason, "status", http.StatusUnsupportedMediaType, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
				}
				return
			}
			policy.observeAccepted()
			next.ServeHTTP(w, req)
		})
	}, nil
}

// isNilHandler 业务作用：在装配时拒绝空接口和带空动态值的处理者，避免发布后才出现无正文入口。
// 参数说明：
// - handler：将被包装的 HTTP 处理者。
// 返回：接口或其可空动态值为空时为 true，不调用业务方法。
func isNilHandler(handler http.Handler) bool {
	if handler == nil {
		return true
	}
	value := reflect.ValueOf(handler)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

// check 业务作用：在业务处理前拒绝歧义或不满足固定媒体合同的请求头。
// 参数说明：
// - values：当前请求的全部 Content-Type 值，必须恰好一个且不超过 4096 字节。
// 返回：通过为负索引；否则返回固定故障索引及有限原因，不保存请求内容。
func (policy *consumesPolicy) check(values []string) (int, string) {
	if len(values) == 0 {
		return 0, "content_type_missing"
	}
	if len(values) != 1 {
		return 1, "content_type_multiple"
	}
	if len(values[0]) == 0 || len(values[0]) > 4096 {
		return 2, "content_type_invalid"
	}
	mediaType, params, err := mime.ParseMediaType(values[0])
	if err != nil {
		return 2, "content_type_invalid"
	}
	if mediaType != policy.mediaType {
		return 3, "content_type_mismatch"
	}
	for name, expected := range policy.params {
		actual, exists := params[name]
		matches := actual == expected
		if name == "charset" {
			matches = strings.EqualFold(actual, expected)
		}
		if !exists || !matches {
			return 4, "content_type_parameter"
		}
	}
	return -1, ""
}

// observeAccepted 业务作用：用后续符合媒体声明的请求结束有限拒绝窗口，不声称业务执行成功。
// 参数说明: 无。
// 返回：仅在已有拒绝窗口时记录 INFO 和抑制数，普通成功请求不逐条记录。
func (policy *consumesPolicy) observeAccepted() {
	for index, reason := range []string{"content_type_missing", "content_type_multiple", "content_type_invalid", "content_type_mismatch", "content_type_parameter"} {
		if decision := policy.faults[index].Recovery(); decision.Emit {
			policy.logger.Info("request media type accepted", "operation", "consumes_accept", "reason", reason, "result", "accepted_media_type", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}
