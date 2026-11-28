package hystrix

import (
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-chi/chi/v5"
	"nasa/nalog"
)

// IsolationRule 配置固定路由模板的共享并发与响应等待，不提供断路器状态机。
type IsolationRule struct {
	Pattern       string `json:"pattern" yaml:"pattern"`
	MaxConcurrent int    `json:"maxConcurrent" yaml:"maxConcurrent"`
	TimeoutMs     uint64 `json:"timeoutMs" yaml:"timeoutMs"`
	TpsWeight     uint64 `json:"tpsWeight" yaml:"tpsWeight"`
}

type isolationCfg struct {
	pattern       string
	maxConcurrent int
	timeout       uint64
	tpsWeight     uint64
}

type isolationTable struct {
	id           uint64
	router       *chi.Mux
	cfgByPattern map[string]isolationCfg
	ctxPrefix    string
	owner        *managedRuntimeState
	commands     sync.Map
	protected    atomic.Bool
	routeFault   nalog.EventGate
}

// isolationState 整体发布准备保护或完整路由表，读路径不观察部分候选。
type isolationState struct {
	table *isolationTable
}

var (
	isolationMu        sync.Mutex
	isolation          atomic.Pointer[isolationState]
	isolationSequence  atomic.Uint64
	isolationFault     nalog.EventGate
	isolationBusy      nalog.EventGate
	isolationInstalled nalog.EventGate
)

var (
	// ErrInvalidIsolation 表示候选规则未能整体成立，首次安装保持请求保护态。
	ErrInvalidIsolation = errors.New("hystrix: invalid isolation configuration")
	// ErrIsolationBusy 表示已有候选正在准备，本次不积累另一个等待候选。
	ErrIsolationBusy = errors.New("hystrix: isolation configuration busy")
	// ErrIsolationInitialized 表示包级隔离表已经安装，不支持原地替换。
	ErrIsolationInitialized = errors.New("hystrix: isolation already initialized")
)

// InitIsolation 业务作用：通过兼容入口安装完整路由隔离配置，错误由统一日志记录。
// 参数说明：
// - rules：固定规则集合，不得由请求数据临时生成。
// - contextPath：匹配时按完整路径段移除的服务前缀。
// 返回：无返回值；首次非空配置准备或失败时 Dispatch 返回 503，宿主宜使用 TryInitIsolation 接收错误。
func InitIsolation(rules []IsolationRule, contextPath string) {
	_ = TryInitIsolation(rules, contextPath)
}

// TryInitIsolation 业务作用：完整校验并原子安装一次包级隔离表，避免非法规则被跳过后放行。
// 参数说明：
// - rules：最多 65536 个唯一规则；模式最长 4096 字节，容量范围 0..1048576。
// - contextPath：最长 4096 字节的空值或绝对路径前缀。
// 返回：完整安装成功为 nil；错误不替换已安装表，首次候选失败保留保护态，可用有效配置重试。
func TryInitIsolation(rules []IsolationRule, contextPath string) error {
	if len(rules) == 0 {
		if state := isolation.Load(); state != nil && state.table == nil {
			return ErrInvalidIsolation
		}
		return nil
	}
	if !isolationMu.TryLock() {
		if decision := isolationBusy.Failure(); decision.Emit {
			commandLogger.Warn("isolation configuration busy", "operation", "isolation_prepare", "reason", "configuration_busy", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return ErrIsolationBusy
	}
	registryMu.Lock()
	if managedCommandOwner != nil {
		// 独立表不能占用受管目录，否则原代结束时无法确定规则的撤销归属。
		registryMu.Unlock()
		isolationMu.Unlock()
		return ErrManagedConflict
	}
	if state := isolation.Load(); state != nil && state.table != nil {
		registryMu.Unlock()
		isolationMu.Unlock()
		if decision := isolationInstalled.Failure(); decision.Emit {
			commandLogger.Warn("isolation replacement rejected", "operation", "isolation_prepare", "reason", "already_initialized", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return ErrIsolationInitialized
	}
	// 先发布准备保护，再解析候选；并发请求不能在显式配置尚未成立时绕过隔离。
	isolation.Store(&isolationState{})
	registryMu.Unlock()
	table, reason, err := prepareIsolation(rules, contextPath)
	if err != nil {
		isolationMu.Unlock()
		if decision := isolationFault.Failure(); decision.Emit {
			commandLogger.Error("isolation configuration rejected", "operation", "isolation_prepare", "reason", reason, "protected", true, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return err
	}
	// 完整候选一次发布后才记录生效；日志不持配置锁，旧失败候选不会部分覆盖路由。
	isolation.Store(&isolationState{table: table})
	isolationMu.Unlock()
	for _, gate := range []*nalog.EventGate{&isolationFault, &isolationBusy} {
		if decision := gate.Recovery(); decision.Emit {
			commandLogger.Info("isolation configuration recovered", "operation", "isolation_prepare", "table_id", table.id, "result", "recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	commandLogger.Info("isolation configuration installed", "operation", "isolation_install", "table_id", table.id, "patterns", len(table.cfgByPattern))
	return nil
}

// prepareIsolation 业务作用：在任何命令创建之前验证全部规则并冻结路由参数。
// 参数说明：
// - rules：本次候选的完整配置集合。
// - contextPath：服务路径前缀。
// 返回：完整不可变表，或有限失败原因及错误；不记录原始配置或启动周期任务。
func prepareIsolation(rules []IsolationRule, contextPath string) (*isolationTable, string, error) {
	prefix := strings.TrimRight(strings.TrimSpace(contextPath), "/")
	if len(rules) > 65536 || len(contextPath) > 4096 || (prefix != "" && !strings.HasPrefix(prefix, "/")) {
		return nil, "invalid_configuration", ErrInvalidIsolation
	}
	table := &isolationTable{
		id:           isolationSequence.Add(1),
		router:       chi.NewRouter(),
		cfgByPattern: make(map[string]isolationCfg, len(rules)),
		ctxPrefix:    prefix,
	}
	for index, rule := range rules {
		if len(rule.Pattern) == 0 || len(rule.Pattern) > 4096 || !strings.HasPrefix(rule.Pattern, "/") || rule.MaxConcurrent < 0 || rule.MaxConcurrent > 1048576 || rule.TimeoutMs > uint64(math.MaxInt64/int64(time.Millisecond)) {
			return nil, "invalid_rule", fmt.Errorf("%w: rule %d", ErrInvalidIsolation, index)
		}
		route := normalizePattern(rule.Pattern)
		if _, exists := table.cfgByPattern[route]; exists {
			// 规范化后重名不能由后项静默覆盖，否则实际隔离容量取决于输入顺序。
			return nil, "duplicate_pattern", fmt.Errorf("%w: duplicate rule %d", ErrInvalidIsolation, index)
		}
		if !insertIsolationRoute(table.router, route) {
			// 路由解析失败时整批拒绝，不把其它成功插入项作为部分有效配置发布。
			return nil, "invalid_pattern", fmt.Errorf("%w: route %d", ErrInvalidIsolation, index)
		}
		table.cfgByPattern[route] = isolationCfg{
			pattern:       rule.Pattern,
			maxConcurrent: rule.MaxConcurrent,
			timeout:       rule.TimeoutMs,
			tpsWeight:     rule.TpsWeight,
		}
	}
	seen := make(map[string]struct{}, len(table.cfgByPattern))
	err := chi.Walk(table.router, func(method, route string, handler http.Handler, middleware ...func(http.Handler) http.Handler) error {
		seen[route] = struct{}{}
		return nil
	})
	if err != nil || len(seen) != len(table.cfgByPattern) {
		// 不同参数名可能落入同一路由节点；禁止后项覆盖前项后仍宣称所有规则已生效。
		return nil, "conflicting_pattern", ErrInvalidIsolation
	}
	return table, "", nil
}

// insertIsolationRoute 业务作用：把第三方路由解析异常转换为候选拒绝，避免泄漏原始模式。
// 参数说明：
// - router：尚未发布的候选路由器。
// - route：已完成基本范围校验的固定模式。
// 返回：完整插入为 true；panic 为 false，候选整体由调用方废弃。
func insertIsolationRoute(router *chi.Mux, route string) (ok bool) {
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	router.Handle(route, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	return true
}

// normalizePattern 业务作用：把目录形式的规则补为匹配其子路径的通配模式。
// 参数说明：
// - pattern：宿主配置的路由模式。
// 返回：末尾斜杠追加星号，其它模式保持原样，不使用具体请求参数。
func normalizePattern(pattern string) string {
	if strings.HasSuffix(pattern, "/") {
		return pattern + "*"
	}
	return pattern
}

// Dispatch 业务作用：按完整发布的固定模板选择隔离域，在配置保护态拒绝执行正文。
// 参数说明：
// - next：需要按路由规则包装的业务 handler。
// 返回：中间件；未配置或正常未命中时直接调用业务，准备/失败或路由表不一致时返回 503。
func Dispatch(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		state := isolation.Load()
		if state == nil {
			next.ServeHTTP(w, r)
			return
		}
		state.table.dispatch(w, r, next)
	})
}

// Dispatch 业务作用：将 HTTP 入口固定到当前受管运行时的隔离及排干责任。
// 参数说明：
// - next：隔离通过或正常未匹配时的实际业务 handler。
// 返回：绑定原代的 HTTP 入口，停机后或无有效 owner 时返回 503，旧入口不会取得新代命令。
func (r *ManagedRuntime) Dispatch(next http.Handler) http.Handler {
	var table *isolationTable
	if r != nil && r.state != nil {
		table = r.state.routes
	}
	return http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		table.dispatch(w, request, next)
	})
}

// dispatch 业务作用：按固定相对路径匹配隔离规则，受管表持有原代责任直至路由和业务实际退出。
// 参数说明：
// - w：本次请求的原 HTTP 响应目标。
// - request：原请求及宿主路由元数据。
// - next：正常放行后的实际业务 handler。
// 返回：完整响应；原代失权、目录拒绝或路由表不一致时返回 503。
func (t *isolationTable) dispatch(w http.ResponseWriter, request *http.Request, next http.Handler) {
	if t == nil || t.protected.Load() {
		// 显式隔离缺少完整授权时保护请求，避免以配置尚未成立为由放行业务。
		http.Error(w, "isolation unavailable", http.StatusServiceUnavailable)
		return
	}
	if t.owner != nil {
		// 即使最后没有匹配规则，也要保留当前受管代的路由正文，停机不能释放仍有业务的入口。
		activity, err := t.owner.admit()
		if err != nil {
			http.Error(w, "isolation unavailable", http.StatusServiceUnavailable)
			return
		}
		defer activity.release()
	}
	routeContext := chi.NewRouteContext()
	if !t.router.Match(routeContext, request.Method, isolationRelativePath(request.URL.Path, t.ctxPrefix)) {
		next.ServeHTTP(w, request)
		return
	}
	route := routeContext.RoutePattern()
	cfg, ok := t.cfgByPattern[route]
	if !ok {
		// 路由匹配与容量配置不一致时先保护整表，禁止以缺少证据为由放行。
		t.protected.Store(true)
		http.Error(w, "isolation unavailable", http.StatusServiceUnavailable)
		if decision := t.routeFault.Failure(); decision.Emit {
			commandLogger.Error("isolation route configuration inconsistent", "operation", "isolation_protect", "table_id", t.id, "reason", "route_configuration_missing", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if t.owner != nil {
		route = cfg.pattern
		if matched := chi.RouteContext(request.Context()); matched != nil {
			if template := matched.RoutePattern(); template != "" {
				route = isolationRelativePath(template, t.ctxPrefix)
			}
		}
	}
	command, err := t.getOrCreateCommand(route, cfg)
	if err != nil {
		http.Error(w, "isolation unavailable", http.StatusServiceUnavailable)
		return
	}
	command.runHTTP(w, request, next)
}

// isolationRelativePath 业务作用：请求路径和已匹配模板使用相同的上下文路径边界。
// 参数说明：
// - path：原请求路径或由宿主解析的固定模板。
// - prefix：当前应用配置的根路径。
// 返回：匹配时使用的相对路径。只有完整段前缀会被移除。
func isolationRelativePath(path, prefix string) string {
	if prefix != "" && (path == prefix || strings.HasPrefix(path, prefix+"/")) {
		path = strings.TrimPrefix(path, prefix)
	}
	if path == "" {
		return "/"
	}
	return path
}

var commandCreationMu sync.Mutex

// getOrCreateCommand 业务作用：为固定路由模板唯一创建并发布共享隔离域。
// 参数说明：
// - route：已经匹配的固定模板，不是具体请求路径。
// - cfg：模板冻结的执行配置。
// 返回：已登记命令或原 owner 拒绝。创建与目录发布串行，生效日志在创建锁外输出。
func (t *isolationTable) getOrCreateCommand(route string, cfg isolationCfg) (*Command, error) {
	if v, ok := t.commands.Load(route); ok {
		return v.(*Command), nil
	}
	commandCreationMu.Lock()

	// 双重检查，防并发首次命中时重复建
	if v, ok := t.commands.Load(route); ok {
		commandCreationMu.Unlock()
		return v.(*Command), nil
	}

	opts := Options{
		Name:          route,
		Group:         "isolation",
		MaxConcurrent: cfg.maxConcurrent,
		Timeout:       msToDuration(cfg.timeout),
		TPS:           cfg.tpsWeight,
	}
	var cmd *Command
	var activity *managedActivity
	if t.owner == nil {
		cmd, activity = newCommand(opts)
	} else {
		registryMu.Lock()
		var err error
		cmd, activity, err = t.owner.register(opts)
		registryMu.Unlock()
		if err != nil {
			// 只缓存实际获得目录名额的命令，拒绝后不会形成未授权或无界路由条目。
			commandCreationMu.Unlock()
			return nil, err
		}
	}
	defer activity.release()
	cmd.SetPath(route) // 显示真实路由
	t.commands.Store(route, cmd)
	commandCreationMu.Unlock()
	// 命令先发布后记录生效事件，控制锁不覆盖同步日志输出。
	cmd.observeCreated()
	return cmd, nil
}
