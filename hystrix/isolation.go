package hystrix

// 隔离规则按路由模板共享命令，不以具体请求路径创建执行域。

import (
	"log/slog"
	"net/http"
	"strings"
	"sync"

	"github.com/go-chi/chi/v5"
)

// IsolationRule —— 一条隔离模式的参数（对照 Rust struct IsolationRule）。
// 标签用于宿主从 YAML 或 JSON 反序列化；本组件不读取应用文件。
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

// InitIsolation 业务作用：在首次非空调用时安装包级路由隔离规则。
// 参数说明：
// - rules：由宿主提供的模式与执行配置。
// - contextPath：匹配前移除的路径前缀。
// 返回：无返回值；空配置不安装，非法模式被跳过，安装后不热更新。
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
			//   这里捕获异常后跳过该模式，其它候选规则继续处理。
			func() {
				defer func() {
					_ = recover()
				}()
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

// normalizePattern 业务作用：把目录形式的规则补为匹配其子路径的通配模式。
// 参数说明：
// - pattern：宿主配置的路由模式。
// 返回：末尾斜杠追加星号，其它模式保持原样，不使用具体请求参数。
func normalizePattern(pattern string) string {
	// chi 原生支持 "/download/*"，无需改写；若以 "/" 结尾补个 "*" 使其成为前缀通配。
	if strings.HasSuffix(pattern, "/") {
		return pattern + "*"
	}
	return pattern
}

// Dispatch 业务作用：按已安装规则选择共享命令并隔离 HTTP 执行。
// 参数说明：
// - next：需要按路由规则包装的业务 handler。
// 返回：中间件；没有规则或未命中时直接调用业务，不授予跨请求唯一执行保证。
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

// getOrCreateCommand 业务作用：为固定路由模板唯一创建并发布共享隔离域。
// 参数说明：
// - route：已经匹配的固定模板，不是具体请求路径。
// - cfg：模板冻结的执行配置。
// 返回：已登记命令；创建与目录发布串行，生效日志在创建锁外输出。
func (t *isolationTable) getOrCreateCommand(route string, cfg isolationCfg) *Command {
	if v, ok := t.commands.Load(route); ok {
		return v.(*Command)
	}
	commandCreationMu.Lock()

	// 双重检查，防并发首次命中时重复建
	if v, ok := t.commands.Load(route); ok {
		commandCreationMu.Unlock()
		return v.(*Command)
	}

	opts := Options{
		Name:          route,
		Group:         "isolation",
		MaxConcurrent: cfg.maxConcurrent,
		Timeout:       msToDuration(cfg.timeout),
		TPS:           cfg.tpsWeight,
	}
	cmd := newCommand(opts)
	cmd.SetPath(route) // 显示真实路由
	t.commands.Store(route, cmd)
	commandCreationMu.Unlock()
	// 命令先发布后记录生效事件，控制锁不覆盖同步日志输出。
	cmd.observeCreated()
	return cmd
}
