package naweb

import (
	"errors"
	"log/slog"
	"sync"

	"github.com/go-chi/chi/v5"
	"nasa/nalog"
)

var (
	ErrRegistrySealed = errors.New("naweb: registry is sealed")
	ErrRouterMissing  = errors.New("naweb: router is missing")
	ErrRouteInstall   = errors.New("naweb: router installation failed")
	ErrRouteAborted   = errors.New("naweb: router installation did not return")
)

// Registry 收集经过预检的显式路由，首次开始安装后永久冻结；零值可用，使用后不可复制。
// Add/Routes/Snapshot 可并发调用；宿主 router 的修改和开放仍由宿主串行协调。
type Registry struct {
	mu         sync.Mutex
	routes     []Route
	ownerID    uint64
	state      string
	installing bool
	completed  int
	faults     [7]nalog.EventGate
}

// RegistrySnapshot 描述本地装配责任，不表示宿主已开放请求或完成认证与授权审计。
type RegistrySnapshot struct {
	OwnerID    uint64
	State      string
	Routes     int
	Installing bool
	Completed  int
}

// NewRegistry 业务作用：创建可分阶段收集的路由集合，不修改宿主 router 或开放请求。
// 参数说明: 无。
// 返回：空收集器；容量与描述校验在每次 TryAdd 时整体执行。
func NewRegistry() *Registry {
	return &Registry{}
}

// identityLocked 业务作用：为零值或构造得到的收集器分配固定进程内身份和初始状态。
// 参数说明: 无。
// 返回：固定 owner_id；调用方必须持有 mu，不执行日志 I/O。
func (reg *Registry) identityLocked() uint64 {
	if reg.ownerID == 0 {
		reg.ownerID = webSequence.Add(1)
		reg.state = "collecting"
	}
	return reg.ownerID
}

// Add 业务作用：把整批路由加入可变收集阶段，保持链式装配入口。
// 参数说明：
// - routes：本批描述，调用期间不得由其它 goroutine 修改输入切片。
// 返回：原收集器；描述、冲突、容量或状态拒绝均 panic，集合保持原值。
func (reg *Registry) Add(routes ...Route) *Registry {
	if err := reg.TryAdd(routes...); err != nil {
		panic(err)
	}
	return reg
}

// TryAdd 业务作用：在发布到收集器之前整体预检本批与已有路由，避免保留半批配置。
// 参数说明：
// - routes：待加入的固定描述，闭包捕获资源仍由应用负责。
// 返回：成功原子替换本地集合；失败不加入任何本批路由，日志不持集合锁；接收者不得为 nil。
func (reg *Registry) TryAdd(routes ...Route) error {
	reg.mu.Lock()
	owner := reg.identityLocked()
	var candidate []Route
	var err error
	switch {
	case reg.state != "collecting":
		// 安装开始后不再接受新声明，避免快照与已经对宿主产生的副作用分离。
		err = ErrRegistrySealed
	case len(routes) > MaxRouteCount-len(reg.routes):
		err = ErrRouteCapacity
	default:
		candidate = make([]Route, 0, len(reg.routes)+len(routes))
		candidate = append(candidate, reg.routes...)
		candidate = append(candidate, routes...)
		candidate, err = validateRoutes(candidate)
		if err == nil {
			reg.routes = candidate
		}
	}
	count := len(reg.routes)
	reg.mu.Unlock()
	if err != nil {
		reg.observeFailure(owner, "route_add", err, 0)
		return err
	}
	reg.observeRecovery(owner, 0, 1, 2)
	if len(routes) > 0 {
		registryLogger(owner).Info("route batch collected", "operation", "route_add", "added", len(routes), "count", count)
	}
	return nil
}

// Routes 业务作用：返回独立描述切片，供宿主核对收集内容而不暴露可变集合。
// 参数说明: 无。
// 返回：值复制快照；handler 的闭包状态不会深拷贝，接收者不得为 nil。
func (reg *Registry) Routes() []Route {
	reg.mu.Lock()
	defer reg.mu.Unlock()
	return append([]Route(nil), reg.routes...)
}

// Snapshot 业务作用：观察冻结状态与实际安装调用的完成数，不等待外部 router 或日志输出。
// 参数说明: 无。
// 返回：collecting/installing/mounted/failed；Installing 包含终态日志责任，Completed 只计正常返回的 Method 调用。
func (reg *Registry) Snapshot() RegistrySnapshot {
	reg.mu.Lock()
	defer reg.mu.Unlock()
	owner := reg.identityLocked()
	return RegistrySnapshot{
		OwnerID:    owner,
		State:      reg.state,
		Routes:     len(reg.routes),
		Installing: reg.installing,
		Completed:  reg.completed,
	}
}

// Mount 业务作用：把已收集的固定描述安装到尚未开放请求的宿主 router。
// 参数说明：
// - router：本次安装的唯一目标，不得并发修改或处理请求。
// 返回：实际安装和日志结束后返回；失败 panic，目标可能已有部分副作用，不能直接开放请求。
func (reg *Registry) Mount(router chi.Router) {
	if err := reg.TryMount(router); err != nil {
		panic(err)
	}
}

// TryMount 业务作用：冻结收集集合，先准备全部媒体包装，再逐条安装并保留外部调用责任。
// 参数说明：
// - router：尚未服务请求的宿主路由器；nil 可重新指定有效目标后重试。
// 返回：成功后状态 mounted；安装阶段错误为 failed 且永久冻结，Goexit 仍退出当前 goroutine，不能宣称回滚。
func (reg *Registry) TryMount(router chi.Router) (err error) {
	reg.mu.Lock()
	owner := reg.identityLocked()
	if reg.state != "collecting" {
		// 任何安装尝试都可能已影响目标；同一收集器不能重叠或重新安装。
		reg.mu.Unlock()
		reg.observeFailure(owner, "route_mount", ErrRegistrySealed, 0)
		return ErrRegistrySealed
	}
	if isNilHandler(router) {
		reg.mu.Unlock()
		reg.observeFailure(owner, "route_mount", ErrRouterMissing, 0)
		return ErrRouterMissing
	}
	reg.state, reg.installing = "installing", true
	routes := append([]Route(nil), reg.routes...)
	reg.mu.Unlock()

	returned := false
	defer func() {
		failure := recover()
		if !returned {
			if failure != nil {
				err = ErrRouteInstall
			} else {
				err = ErrRouteAborted
			}
		}
		reg.mu.Lock()
		completed := reg.completed
		if err != nil {
			// 先永久关闭装配资格，再记录失败；宿主必须丢弃或自行处置可能已改变的 router。
			reg.state = "failed"
		}
		reg.mu.Unlock()
		if err != nil {
			reg.observeFailure(owner, "route_mount", err, completed)
		} else {
			registryLogger(owner).Info("route installation completed", "operation", "route_mounted", "count", completed)
		}
		reg.mu.Lock()
		reg.installing = false
		if err == nil {
			reg.state = "mounted"
		}
		reg.mu.Unlock()
	}()
	reg.observeRecovery(owner, 3)
	handlers, err := prepareRouteHandlers(routes)
	if err != nil {
		returned = true
		return err
	}
	registryLogger(owner).Info("route installation prepared", "operation", "route_prepare", "count", len(routes))
	for index, route := range routes {
		// 候选全部准备后才执行外部修改；chi 没有回滚协议，失败不能伪装为目标未变化。
		router.Method(route.Method, route.Path, handlers[index])
		reg.mu.Lock()
		reg.completed++
		reg.mu.Unlock()
	}
	returned = true
	return nil
}

// registryLogger 业务作用：以固定组件和收集器身份关联装配事件，不记录业务路径或媒体参数。
// 参数说明：
// - owner：进程内收集器身份，不是外部权限凭据。
// 返回：借用 nalog 的 logger，不创建或关闭日志 owner。
func registryLogger(owner uint64) *slog.Logger {
	return webLogger.With("runtime", "registry", "owner_id", owner)
}

// observeFailure 业务作用：按固定七类来源观察装配拒绝和未知外部副作用，避免任意输入扩展状态。
// 参数说明：
// - owner：收集器固定身份。
// - operation：固定调用阶段名称。
// - err：内部分类错误，不输出错误正文。
// - completed：已正常返回的 Method 数，不推断当前失败调用是否产生副作用。
// 返回：首次或间隔到期记录事件，其余计入有限抑制状态；不持集合锁。
func (reg *Registry) observeFailure(owner uint64, operation string, err error, completed int) {
	index, reason := registryFailure(err)
	decision := reg.faults[index].Failure()
	if !decision.Emit {
		return
	}
	level := slog.LevelError
	if err == ErrRegistrySealed || err == ErrRouteCapacity {
		level = slog.LevelWarn
	}
	registryLogger(owner).Log(nil, level, "route operation rejected", "operation", operation, "reason", reason, "completed", completed, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
}

// observeRecovery 业务作用：只在对应配置成功通过时记录恢复，不把已失败的安装宣称为恢复。
// 参数说明：
// - owner：收集器身份。
// - indices：本次已重新满足的固定校验类别。
// 返回：有既往失败时记录 INFO 及抑制数，不重新执行历史安装。
func (reg *Registry) observeRecovery(owner uint64, indices ...int) {
	for _, index := range indices {
		if decision := reg.faults[index].Recovery(); decision.Emit {
			registryLogger(owner).Info("route configuration observed valid", "operation", "route_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}

// registryFailure 业务作用：将内部错误映射为固定日志来源，避免泄漏路径、参数或 panic 正文。
// 参数说明：
// - err：装配错误。
// 返回：固定数组索引和有限原因；未知错误归为配置无效。
func registryFailure(err error) (int, string) {
	switch err {
	case ErrRouteConflict:
		return 1, "route_conflict"
	case ErrRouteCapacity:
		return 2, "route_capacity"
	case ErrRouterMissing:
		return 3, "router_missing"
	case ErrRegistrySealed:
		return 4, "registry_sealed"
	case ErrRouteInstall:
		return 5, "installation_failed"
	case ErrRouteAborted:
		return 6, "installation_aborted"
	default:
		return 0, "route_invalid"
	}
}
