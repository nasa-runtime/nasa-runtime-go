package hystrix

// isolation.go —— 配置驱动的路由级 bulkhead 隔离（对照 Rust lib.rs 的 ④ init_isolation + dispatch）。
//
// 重申：本实现【不做真熔断】，这里只是把 yml 里 hystrix.isolation 的路由模式（如 "/download/*"）
//   建成 chi 路由树（Trie 匹配），用一个全局中间件 Dispatch 每请求剥掉 context-path 后匹配；
//   命中就按【真实路由】懒建一个 Command（bulkhead+超时+指标）套上去。
//
// 对照 Rust：matchit::Router → chi.Mux（chi 内部就是基数树/Trie 路由）；
//   dashmap 懒加载缓存 → sync.Map；OnceLock 全局表 → 包级 var + sync.Once。

import (
	"log/slog"
	"net/http"
	"strings"
	"sync"

	"github.com/go-chi/chi/v5"
)

// IsolationRule —— 一条隔离模式的参数（对照 Rust struct IsolationRule）。
// 标签让业务能直接从 yml(YAML) / JSON 反序列化进来（要求："勿改 go.mod"，故仅打标签，由调用方用已有库反序列化）。
type IsolationRule struct {
	// Pattern —— 路由模式（如 "/download/*"）。从 map 反序列化时通常是 key，这里也允许内联。
	Pattern string `json:"pattern" yaml:"pattern"`
	// MaxConcurrent —— 并发上限 = 信号量许可数。
	MaxConcurrent int `json:"maxConcurrent" yaml:"maxConcurrent"`
	// TimeoutMs —— 单请求超时（毫秒）。
	TimeoutMs uint64 `json:"timeoutMs" yaml:"timeoutMs"`
	// TpsWeight —— None(0) 不计 TPS / >0 计入（对照 Rust Option<u64>）。
	TpsWeight uint64 `json:"tpsWeight" yaml:"tpsWeight"`
}

// isolationCfg —— 运行期的一条隔离规则（对照 Rust struct IsolationCfg）。
type isolationCfg struct {
	pattern       string // 原始模式（如 "/download/*"）
	maxConcurrent int
	timeout       uint64 // ms
	tpsWeight     uint64
}

// isolationTable —— 全局隔离表（对照 Rust struct IsolationTable）。
type isolationTable struct {
	// router —— chi 路由树：把每条模式注册成一条路由，Dispatch 用 Match 查它（Trie 匹配）。
	router *chi.Mux
	// cfgByPattern —— 模式串 → 规则参数。Match 命中后用 RoutePattern() 拿到模式，再据此取参数。
	cfgByPattern map[string]isolationCfg
	// ctxPrefix —— context-path（如 "/rust-simple-mvc"）；Dispatch 匹配前从 path 剥掉，让 yml 模式写相对路径。
	ctxPrefix string
	// commands —— 模式 → 懒加载的 Command（对照 Rust dashmap，同模式所有请求共用一个桶）。
	commands sync.Map // map[string]*Command
}

// 全局隔离表（对照 Rust ISOLATION: OnceLock<IsolationTable>）。启动时 InitIsolation 一次；
//
//	没配 hystrix.isolation 则保持 nil（Dispatch 全放行）。
var (
	isolationOnce sync.Once
	isolation     *isolationTable
)

// InitIsolation —— 启动时调用一次：把 yml 的 hystrix.isolation 建成 chi 路由树（对照 Rust init_isolation）。
//
// 参数：
//
//	rules       —— 隔离规则列表（每条含 Pattern）。可由业务从 yml/JSON 反序列化得到。
//	contextPath —— 服务 context-path（如 "/rust-simple-mvc"）；匹配前从 path 剥掉，使 yml 模式写相对路径。
//
// rules 为空则不初始化 → Dispatch 全部放行（= 配置驱动隔离未启用）。sync.Once 保证只建一次。
func InitIsolation(rules []IsolationRule, contextPath string) {
	if len(rules) == 0 {
		return
	}
	isolationOnce.Do(func() {
		router := chi.NewRouter()
		cfgByPattern := make(map[string]isolationCfg, len(rules))
		// 一个空 handler 占位：Dispatch 只用 router.Match 做"是否命中 + 取模式"，从不真正 ServeHTTP 它。
		nop := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
		for _, rule := range rules {
			route := normalizePattern(rule.Pattern)
			// 把模式注册成一条 ANY-method 路由（chi 的 Trie 节点）。重复/非法模式由 chi panic，
			//   这里用 recover 包一层只告警跳过，不让整个启动崩（对照 Rust insert 失败只 warn）。
			func() {
				defer func() { _ = recover() }()
				router.Handle(route, nop)
				cfgByPattern[route] = isolationCfg{
					pattern:       rule.Pattern,
					maxConcurrent: rule.MaxConcurrent,
					timeout:       rule.TimeoutMs,
					tpsWeight:     rule.TpsWeight,
				}
			}()
		}
		isolation = &isolationTable{
			router:       router,
			cfgByPattern: cfgByPattern,
			// 去掉 context-path 末尾斜杠（contextPath 为空则 ctxPrefix=""）
			ctxPrefix: strings.TrimRight(strings.TrimSpace(contextPath), "/"),
		}
		slog.Info("hystrix config-driven isolation initialized", "patterns", len(cfgByPattern))
	})
}

// normalizePattern —— 把 "/download/*" 这种通配模式转成 chi 的 catch-all 写法（对照 Rust normalize_pattern）。
// chi 用 "/*" 作通配 catch-all（必须在末尾），本就与 Rust 风格一致；其余具体路由原样返回。
// chi 的 "/download/*" 写法可直接用，故这里基本是恒等映射，保留函数以对齐 Rust 结构 + 防御异常写法。
func normalizePattern(pattern string) string {
	// chi 原生支持 "/download/*"，无需改写；若以 "/" 结尾补个 "*" 使其成为前缀通配。
	if strings.HasSuffix(pattern, "/") {
		return pattern + "*"
	}
	return pattern
}

// Dispatch —— 全局中间件（对照 Rust dispatch）：拿请求 path 在 chi 路由树上匹配（Trie）。
//
//	命中 → 按【真实匹配到的路由模板】懒建/复用 Command，套 bulkhead+超时+指标后执行；
//	未命中 / 未初始化 → 直接放行（不影响硬编码路由和无需隔离的路由）。
//
// 用法：把整个 app 套一层 r.Use(hystrix.Dispatch)。
func Dispatch(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		table := isolation
		// 没配 hystrix.isolation → 未初始化 → 全部放行
		if table == nil {
			next.ServeHTTP(w, r)
			return
		}
		// 剥掉 context-path 前缀，得相对路径再匹配（"/rust-simple-mvc/download/x" → "/download/x"）。
		full := r.URL.Path
		rel := full
		if table.ctxPrefix != "" {
			if s, ok := strings.CutPrefix(full, table.ctxPrefix); ok {
				rel = s
			}
		}
		if rel == "" {
			rel = "/"
		}

		// 用 chi 的 Match 做"是否命中 + 取模式"——不真正 ServeHTTP 占位 handler（对标 Rust trie.at）。
		// chi.NewRouteContext() 造一个空路由上下文；Match 命中后会把 RoutePattern 填进去。
		rctx := chi.NewRouteContext()
		if !table.router.Match(rctx, r.Method, rel) {
			// 没匹配到 → 不隔离，放行（硬编码路由走这条，不被双重包裹）
			next.ServeHTTP(w, r)
			return
		}

		// 命中：拿到匹配到的【路由模板】（如 "/download/*"）作为桶身份。
		//   对标 Rust：用 MatchedPath 而非具体路径——按 handler 有界，不会让每个文件名炸出新桶。
		route := rctx.RoutePattern()
		cfg, ok := table.cfgByPattern[route]
		if !ok {
			// 理论兜底：Match 命中但 cfg 表里没有（不应发生）→ 放行
			next.ServeHTTP(w, r)
			return
		}

		// 按【真实路由】取/建独立 Command（懒加载，对标 dashmap computeIfAbsent）。
		cmd := table.getOrCreateCommand(route, cfg)
		// 命中 → 套 bulkhead + 超时 + 指标执行（复用 Command 的 runHTTP）。
		cmd.runHTTP(w, r, next)
	})
}

var commandCreationMu sync.Mutex

// getOrCreateCommand —— 按路由模板懒建/复用 Command。
// 使用双重检查锁（commandCreationMu）避免并发首次命中时重复创建 Command，
// 从而彻底防止无用的 Command 实例被注册进全局 REGISTRY 造成内存泄漏。
func (t *isolationTable) getOrCreateCommand(route string, cfg isolationCfg) *Command {
	if v, ok := t.commands.Load(route); ok {
		return v.(*Command)
	}
	commandCreationMu.Lock()
	defer commandCreationMu.Unlock()

	// 双重检查，防并发首次命中时重复建
	if v, ok := t.commands.Load(route); ok {
		return v.(*Command)
	}

	opts := Options{
		Name:          route,
		Group:         "isolation",
		MaxConcurrent: cfg.maxConcurrent,
		Timeout:       msToDuration(cfg.timeout),
		TPS:           cfg.tpsWeight,
	}
	cmd := NewCommand(opts)
	cmd.SetPath(route) // 显示真实路由
	t.commands.Store(route, cmd)
	return cmd
}
