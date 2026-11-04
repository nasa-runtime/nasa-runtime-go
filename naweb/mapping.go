// Package naweb 提供基于 net/http 与 chi 的路由注册和媒体类型中间件。
// 路由显式装配；Produces 与 Consumes 约束不代替身份认证、授权或业务参数校验。
package naweb

import (
	"bufio"
	"fmt"
	"net"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"
)

// ────────────────────────────────────────────────────────────────────────────
// Route —— 一条路由 of 描述(替代 Rust #[get_mapping] 注解收进 ROUTES 的 RouteEntry)
// ────────────────────────────────────────────────────────────────────────────

// Route 描述一条路由的全部元数据,等价 Rust 侧 crate::__mvc::RouteEntry。
type Route struct {
	Method   string           // "GET" / "POST"(注册时调对应的 chi 方法 + 日志展示)
	Path     string           // 路由路径,必须以 '/' 开头
	Handler  http.HandlerFunc // 业务处理函数
	Produces string           // 非空 → 包一层 ProducesMiddleware,强制响应头 Content-Type
	Consumes string           // 非空 → 包一层 ConsumesMiddleware,请求 Content-Type 前缀不符返 415
}

// Option 是 Get/Post 的可选配置(对应 Rust 注解里的 produces= / consumes= 具名参数)。
// Rust 用宏解析 key=value;Go 用函数式选项(functional options),是 Go 的惯用写法。
type Option func(*Route)

// WithProduces 设置 produces(响应强制 Content-Type),对应 Rust 注解的 produces="..."。
func WithProduces(contentType string) Option {
	return func(r *Route) { r.Produces = contentType }
}

// WithConsumes 设置 consumes(要求请求 Content-Type 前缀匹配,否则 415),对应注解的 consumes="..."。
func WithConsumes(contentType string) Option {
	return func(r *Route) { r.Consumes = contentType }
}

// ────────────────────────────────────────────────────────────────────────────
// 便捷构造 —— 替代 #[get_mapping] / #[post_mapping] 注解
// ────────────────────────────────────────────────────────────────────────────

// Get 构造一条 GET 路由,等价 Rust 的 #[get_mapping(path, produces=?, consumes=?)]。
// GET 无 body,不默认 consumes(对齐 Rust:只有 POST 才默认 application/json)。
func Get(path string, h http.HandlerFunc, opts ...Option) Route {
	return newRoute(http.MethodGet, path, h, opts)
}

// Post 构造一条 POST 路由,等价 Rust 的 #[post_mapping(path, produces=?, consumes=?)]。
// ★ 与 Get 唯一区别:未显式指定 consumes 时【默认 "application/json"】。
// 原因(对齐 Rust mapping-macro):POST 通常携带 JSON body,默认就校验 Content-Type 为 JSON;
// 要收表单则显式 WithConsumes("application/x-www-form-urlencoded") 覆盖默认。
func Post(path string, h http.HandlerFunc, opts ...Option) Route {
	r := newRoute(http.MethodPost, path, h, opts)
	// 默认只在 opts 没显式设过 consumes 时才生效——显式值优先。
	if r.Consumes == "" {
		r.Consumes = "application/json"
	}
	return r
}

// newRoute 是 Get/Post 的公共构造:应用选项 + 校验 path。
// path 校验对齐 Rust:必须以 '/' 开头。Rust 在【编译期】由宏报错;Go 没有宏,
// 改在构造时 panic 给清晰信息(路由表是程序启动期定义的,非法 path 属编码错误,fail-fast)。
func newRoute(method, path string, h http.HandlerFunc, opts []Option) Route {
	r := Route{Method: method, Path: path, Handler: h}
	for _, opt := range opts {
		opt(&r)
	}
	if err := validatePath(path); err != nil {
		panic(fmt.Sprintf("mapping.%s: %v", method, err))
	}
	if h == nil {
		panic(fmt.Sprintf("mapping.%s(%q): handler 不能为 nil", method, path))
	}
	return r
}

// validatePath 校验 path 以 '/' 开头(对齐 axum/chi 的路由约定:相对 mount 点的绝对路径)。
// chi 的 r.Method 在 path 不以 '/' 开头时也会运行期 panic,这里提前给更友好的信息。
func validatePath(path string) error {
	if !strings.HasPrefix(path, "/") {
		return fmt.Errorf("path 必须以 '/' 开头(当前: %q),如 \"/%s\"", path, strings.TrimPrefix(path, "/"))
	}
	return nil
}

// ────────────────────────────────────────────────────────────────────────────
// Register —— 把路由装进 chi.Router(替代 mvc_router! + linkme 自动收集 + register_all)
// ────────────────────────────────────────────────────────────────────────────

// Register 把一条或多条路由注册到 chi.Router。
// 这是对 Rust「mvc_router! 生成收集器 + linkme 链接期收集 + register_all 遍历装配」整条链路的
// 显式替代:Rust 那边路由散在各处贴注解、链接器自动收集;Go 这边在一处显式列出要注册哪些路由。
//
// produces/consumes 非空时,自动给该路由包上对应中间件(对齐 Rust 给每路由 .layer(from_fn(...))):
//   - consumes:校验请求 Content-Type,前缀不符在进 handler 前返 415;
//   - produces:handler 返回后强制设响应头 Content-Type。
//
// 两者都有时,链路为 Consumes(先校验请求) → Produces(再定响应头) → Handler。
func Register(r chi.Router, routes ...Route) {
	for _, rt := range routes {
		// 收集本路由要套的中间件。chi 用 r.With(mw...) 派生一个带中间件的子 Router 再绑路由,
		// 等价 Rust 的 .route(path, get(handler).layer(from_fn(mw)))——中间件只作用于这一条路由。
		var mws []func(http.Handler) http.Handler
		if rt.Consumes != "" {
			mws = append(mws, ConsumesMiddleware(rt.Consumes))
		}
		if rt.Produces != "" {
			mws = append(mws, ProducesMiddleware(rt.Produces))
		}

		router := r
		if len(mws) > 0 {
			router = r.With(mws...)
		}

		// 按 Method 调 chi 对应方法。chi.Router 暴露了 Get/Post/... 便捷方法,
		// 这里走通用的 router.Method(method, path, handler) 以统一处理。
		router.Method(rt.Method, rt.Path, rt.Handler)
	}
}

// ────────────────────────────────────────────────────────────────────────────
// 中间件 —— 可单独使用,也被 Register 自动套用
// ────────────────────────────────────────────────────────────────────────────

// ConsumesMiddleware 校验请求 Content-Type 必须以 contentType 开头,否则返 415。
// 对齐 Rust consumes 语义:取 Content-Type 头,strings.HasPrefix(v, contentType) 判定
// (用前缀而非全等是因为 "application/json; charset=utf-8" 这类带参数的也应放行);
// 头缺失或不匹配 → 415 Unsupported Media Type,在进 handler 前就拦掉。
func ConsumesMiddleware(contentType string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			ct := req.Header.Get("Content-Type")
			if !strings.HasPrefix(ct, contentType) {
				w.WriteHeader(http.StatusUnsupportedMediaType) // 415
				_, _ = fmt.Fprintf(w, "[%s] requires Content-Type: %s", req.URL.Path, contentType)
				return
			}
			next.ServeHTTP(w, req)
		})
	}
}

// ProducesMiddleware 强制把响应 Content-Type 设为 contentType。
// 对齐 Rust produces 语义(mapping-macro: handler 返回后 `headers_mut().insert(CONTENT_TYPE,...)`
// 强制覆盖)：即便 handler 自己 Set 了别的 Content-Type，最终对外也以 produces 为准。
//
// 旧实现在 handler【之前】Set 只是给默认值——handler 随后 Set 成别的会胜出，produces 被覆盖，
// 与 Rust「强制覆盖」相反。现用 producesWriter 包裹：在【写响应头的那一刻】（WriteHeader/首次 Write）
// 把 Content-Type 强制改回 produces 值，覆盖 handler 设 of 任何值。不缓冲 body、不破坏流式。
func ProducesMiddleware(contentType string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			pw := producesWriter{
				ResponseWriter: w,
				ct:             contentType,
			}

			// 检测并动态适配底层 ResponseWriter 支持的附加接口（Flusher / Hijacker）
			// 避免包装后导致下游类型断言失败（如 SSE 依赖的 Flusher，WebSocket 依赖的 Hijacker）
			var wrapped http.ResponseWriter = &pw

			flusher, isFlusher := w.(http.Flusher)
			hijacker, isHijacker := w.(http.Hijacker)

			if isFlusher && isHijacker {
				wrapped = &producesWriterFlusherHijacker{pw, flusher, hijacker}
			} else if isFlusher {
				wrapped = &producesWriterFlusher{pw, flusher}
			} else if isHijacker {
				wrapped = &producesWriterHijacker{pw, hijacker}
			}

			next.ServeHTTP(wrapped, req)
		})
	}
}

// producesWriter 包裹 ResponseWriter：在响应头落定的那一刻强制把 Content-Type 设为 produces 值，
// 覆盖 handler 自设的任何 Content-Type（对齐 Rust 的强制覆盖语义）。单 goroutine 使用、无需锁。
type producesWriter struct {
	http.ResponseWriter
	ct    string
	wrote bool
}

func (w *producesWriter) forceCT() {
	if !w.wrote {
		w.Header().Set("Content-Type", w.ct) // 强制覆盖：produces 胜出
		w.wrote = true
	}
}

func (w *producesWriter) WriteHeader(code int) {
	w.forceCT()
	w.ResponseWriter.WriteHeader(code)
}

func (w *producesWriter) Write(b []byte) (int, error) {
	w.forceCT() // 隐式 200 也先强制 CT 再写
	return w.ResponseWriter.Write(b)
}

// 下方为接口保留辅助包装类型

type producesWriterFlusher struct {
	producesWriter
	http.Flusher
}

func (w *producesWriterFlusher) Flush() {
	w.Flusher.Flush()
}

type producesWriterHijacker struct {
	producesWriter
	http.Hijacker
}

func (w *producesWriterHijacker) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.Hijacker.Hijack()
}

type producesWriterFlusherHijacker struct {
	producesWriter
	http.Flusher
	http.Hijacker
}

func (w *producesWriterFlusherHijacker) Flush() {
	w.Flusher.Flush()
}

func (w *producesWriterFlusherHijacker) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.Hijacker.Hijack()
}
