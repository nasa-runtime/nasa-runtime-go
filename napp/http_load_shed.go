package napp

import (
	"errors"
	"net/http"
	"strconv"
	"sync/atomic"
)

var ErrHTTPLoadShedConfig = errors.New("napp: invalid HTTP concurrency protection")

// HTTPLoadShedOptions 固定 HTTP 处理链的全局并发额度与过载重试提示。
type HTTPLoadShedOptions struct {
	MaxInFlight       int
	RetryAfterSeconds uint64
}

// HTTPLoadShed 在同一部署副本的多个 HTTP 路由之间共享无排队的并发门禁。
type HTTPLoadShed struct {
	state *httpLoadShedState
}

type httpLoadShedState struct {
	active     chan struct{}
	rejected   atomic.Uint64
	retryAfter string
}

// HTTPLoadShedSnapshot 描述当前副本所持实际处理额度和过载拒绝数。
type HTTPLoadShedSnapshot struct {
	InFlight int
	Rejected uint64
}

// NewHTTPLoadShed 构建不会等待空槽的 HTTP 并发保护。
//
// 业务作用：防止过载请求积压内存和下游连接，同时保留已接纳请求的整个处理责任。
// 参数说明:
//   - options：正并发额度及原过载 Retry-After 秒数。
//
// 返回：可共享的独立门禁；无效并发拒绝，不启动队列或后台工作。
func NewHTTPLoadShed(options HTTPLoadShedOptions) (*HTTPLoadShed, error) {
	if options.MaxInFlight < 1 {
		return nil, ErrHTTPLoadShedConfig
	}
	return &HTTPLoadShed{
		state: &httpLoadShedState{
			active:     make(chan struct{}, options.MaxInFlight),
			retryAfter: strconv.FormatUint(options.RetryAfterSeconds, 10),
		},
	}, nil
}

// Middleware 在实际 HTTP 下游开始前竞争原副本处理额度。
//
// 业务作用：调用者取消或等待结束不能提前归还仍在处理的额度，满额请求立即拒绝。
// 参数说明:
//   - next：原 HTTP 业务处理链，必须有实际处理者。
//
// 返回：持有额度执行实际处理链直到结束；过载时返回 503 及固定重试提示，不读取原请求正文。
func (limit *HTTPLoadShed) Middleware(next http.Handler) (http.Handler, error) {
	if limit == nil || limit.state == nil || nilResourceValue(next) {
		return nil, ErrHTTPLoadShedConfig
	}
	state := limit.state
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		ctx := request.Context()
		if quotaRequestEnded(ctx) {
			writeQuotaResponse(writer, http.StatusServiceUnavailable, "service unavailable")
			return
		}
		select {
		case state.active <- struct{}{}:
			// 只由实际处理栈释放资格，保持同步正文写入、panic 清理和协作取消的原责任。
			defer func() {
				<-state.active
			}()
		default:
			state.rejected.Add(1)
			writer.Header().Set("Retry-After", state.retryAfter)
			writeQuotaResponse(writer, http.StatusServiceUnavailable, "service overloaded")
			return
		}
		// 同一请求在取得额度前可能已失去原期限，不能继续触发业务。
		if quotaRequestEnded(ctx) {
			writeQuotaResponse(writer, http.StatusServiceUnavailable, "service unavailable")
			return
		}
		next.ServeHTTP(writer, request)
	}), nil
}

// Snapshot 读取本地 HTTP 并发保护的当前事实。
//
// 业务作用：观察实际执行而非等待方状态，不读取请求、身份或连接数据。
// 参数说明: 无。
// 返回：当前在途数及累计过载拒绝，两个值独立采样，未初始化时返回零值。
func (limit *HTTPLoadShed) Snapshot() HTTPLoadShedSnapshot {
	if limit == nil || limit.state == nil {
		return HTTPLoadShedSnapshot{}
	}
	return HTTPLoadShedSnapshot{
		InFlight: len(limit.state.active),
		Rejected: limit.state.rejected.Load(),
	}
}
