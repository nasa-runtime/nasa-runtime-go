// Package napp 负责显式组件计划、共享业务准入和真实退出后的依赖关闭。
// 每个 Application 只能启动一次；新一代应用必须创建新的 owner 和资源句柄。
package napp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"nasa/nalog"
)

var (
	ErrNotReady           = errors.New("napp: business admission not ready")
	ErrClosed             = errors.New("napp: owner closed")
	ErrStarted            = errors.New("napp: application already started")
	ErrStartupInterrupted = errors.New("napp: startup did not return normally")
)

// Gate 是所有组件共用的业务准入；不能用单组件已完成 Start 代替它。
type Gate struct {
	mu        sync.RWMutex
	open      bool
	closed    bool
	activated chan struct{}
	transport bool
	listening chan struct{}
	revision  uint64
	logger    *slog.Logger
	terminal  atomic.Uint32
}

// Admit 业务作用：将短暂的本地受理动作与全局开放/关闭线性化。
// 参数说明：
// - accept：非阻塞受理动作，不得执行业务正文、I/O 或再次获取本 Gate。
// 返回：关闭或尚未就绪时拒绝；否则返回受理动作的结果。
func (g *Gate) Admit(accept func() error) error {
	return g.admit(false, accept)
}

// admit 业务作用：同步本地受理与停止，只给框架内部监听和注册探针使用启动期传输资格。
// 参数说明：
// - transport：调用者持有框架控制面身份时允许在业务开放前使用传输。
// - accept：在门禁锁内完成的短受理动作。
// 返回：原资格仍有效时执行动作，尚未开放或停止时拒绝。
func (g *Gate) admit(transport bool, accept func() error) error {
	g.mu.RLock()
	defer g.mu.RUnlock()
	// 停机在同一门禁上撤销新业务资格，避免组件依次停止期间继续受理。
	if g.closed {
		return ErrClosed
	}
	if !g.open && !(transport && g.transport) {
		return ErrNotReady
	}
	return accept()
}

// transportReady 业务作用：观察框架持有的实际启动探测资格，供监听和注册监督复验。
// 参数说明: 无。
// 返回：内部传输已授权且应用仍未停止时为 true。
func (g *Gate) transportReady() bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.transport && !g.closed
}

// Ready 业务作用：提供当前生命周期准入状态，不检查动态依赖或授予稍后操作的永久权限。
// 参数说明: 无。
// 返回：当前生命周期是否开放；动态依赖使用Application.IsReady观察并经Application.Admit受理。
func (g *Gate) Ready() bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.open && !g.closed
}

// Activation 业务作用：让已启动的调度循环等待全部组件准备成功后再开始触发。
// 参数说明: 无。
// 返回：只在成功开放时关闭的通知；关闭后的新提交仍由 Admit 拒绝。
func (g *Gate) Activation() <-chan struct{} {
	return g.activated
}

// enableTransport 业务作用：让实际监听与注册监督生成必要证据，启动阶段仍关闭业务入口。
// 参数说明: 无。
// 返回：启动探测获准时为 nil，停止后拒绝。函数只发布内存状态和内部通知。
func (g *Gate) enableTransport() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.enableTransportLocked()
}

// enableTransportLocked 业务作用：在同一生命周期锁内发布一次框架传输权限。
// 参数说明: 无。
// 返回：第一次授权时唤醒框架监听和监督，停止时拒绝。调用者持有门禁写锁。
func (g *Gate) enableTransportLocked() error {
	if g.closed {
		// 停止先撤销控制面和业务权限，迟到的启动不得重新开启传输。
		return ErrClosed
	}
	if !g.transport {
		g.transport = true
		close(g.listening)
	}
	return nil
}

// publishActivationLocked 业务作用：在宿主及全部必需外部证据共同成立时发布业务准入。
// 参数说明: 无。
// 返回：成功时交付观测序号并唤醒业务循环。调用者持有门禁写锁及相应证据保护。
func (g *Gate) publishActivationLocked() (uint64, error) {
	if err := g.enableTransportLocked(); err != nil {
		return 0, err
	}
	// 开放状态和通知使用同一把锁发布，收到通知的消费者才能取得同代业务资格。
	g.open = true
	close(g.activated)
	g.revision++
	return g.revision, nil
}

// observeActivation 业务作用：观察已完成的准入发布，使日志延迟不持有依赖连接的状态锁。
// 参数说明：
// - revision：本次开放所保存的诊断序号。
// 返回：无返回值。日志在全部启动保护范围释放后同步输出。
func (g *Gate) observeActivation(revision uint64) {
	if g.logger != nil {
		g.logger.Info("application admission opened", "operation", "admission_open", "state_sequence", revision)
	}
}

// stop 业务作用：先撤销共享业务资格，再允许各组件停止和排干。
// 参数说明: 无。
// 返回：无返回值；关闭不可逆且可重复。
func (g *Gate) stop() {
	changed, revision := g.protect()
	// 先撤销准入再执行日志 I/O，输出阻塞不能延后保护态；序号区分并发观察顺序。
	if changed {
		g.observeStop(revision)
	}
}

// Component 描述一个独立 owner 的依赖和阶段；空回调表示该阶段没有动作。
// Prepare 失败时也会调用本组件的停止、排干及关闭，因此回调必须容忍部分初始化。
type Component struct {
	Name          string                              // 稳定且唯一的名称，不自动 trim 或改写。
	Dependencies  []string                            // 必须存在的资源 owner；计划复制并冻结该列表。
	Prepare       func(context.Context, *Scope) error // 校验并获取资源，不开放业务。
	Start         func(context.Context) error         // 启动控制循环，业务仍须等待共享 Gate。
	StopAdmission func()                              // 本地非阻塞停止新增工作，不释放正在使用的依赖。
	Drain         func(context.Context) error         // 只有真实责任全部退出才返回 nil；错误表示必须保留依赖。
	Close         func() error                        // 在全部消费责任和资源借用退出后关闭自身资源。

	partitionPlan     *partitionPlan
	httpListener      *applicationHTTPServerOwner
	httpAuthorization *authorizationComponent
	discoveryRuntime  *DiscoveryRuntime
	discoveryBinding  *discoveryRegistrationBinding
	discoveryManaged  map[string]DiscoveryRegistrationReadiness
}

// Report 是独立的关闭观察结果，不把等待超时记为工作已终止。
type Report struct {
	OwnerID          uint64         // 当前进程内的应用实例身份，用于关联同名组件的不同生命周期。
	Ready            bool           // 生命周期已开放且显式绑定的动态依赖当前满足就绪策略。
	Closed           bool           // 是否完成全部关闭动作；关闭错误仍通过 Err 暴露。
	Pending          []string       // 尚未确认释放的组件，按依赖准备顺序排列。
	Err              error          // 首条与最近失败的独立集合；发生省略时包含 ErrFailureHistoryTruncated。
	Failures         uint64         // 累计非 nil 失败记录数，不去重，达到 uint64 上限后饱和。
	DroppedFailures  uint64         // 已省略的中间失败记录数，达到 uint64 上限后饱和。
	StopReason       StopReason     // 首次登记的停止分类，后续清理失败不能覆盖。
	Signal           ShutdownSignal // 首次停止来自进程信号时的固定类别，其它原因为SignalNone。
	StopErr          error          // 首次停止的原错误引用；显式请求没有业务错误。
	ShutdownDeadline time.Time      // 首次停止确定的共享绝对期限；零值表示没有全局停机期限。
}

// Application 拥有冻结计划、共享准入、已取得资源和持续的关闭责任。
type Application struct {
	mu               sync.Mutex
	plan             []Component
	gate             *Gate
	directory        *directory
	started          bool
	stopping         bool
	closed           bool
	prepared         int
	released         map[string]bool
	startupDone      chan struct{}
	startupFacade    bool
	stopAttempt      chan struct{}
	startCancel      context.CancelFunc
	startupGuards    []func(func() error) error
	stopControl      sync.Mutex
	stopRequested    chan struct{}
	stopReason       StopReason
	stopSignal       ShutdownSignal
	stopErr          error
	shutdownTimeout  time.Duration
	shutdownCtx      context.Context
	shutdownCancel   context.CancelFunc
	shutdownDeadline time.Time
	failures         failureHistory
	id               uint64
	logger           *slog.Logger
	observations     []componentObservation
	waitFault        nalog.EventGate
	criticalFault    nalog.EventGate
	startFault       nalog.EventGate
	historyFault     nalog.EventGate

	readiness               *ReadinessRegistry
	initializerReadiness    *ReadinessRegistry
	registrationKeys        sync.Map
	discoveryStartup        []string
	grpcRegistrationStartup bool
	discoveryChanged        chan struct{}
	shutdownTasks           *shutdownTaskGroup
	readinessFault          nalog.EventGate
	diagnosticSources       *diagnosticSources
}

// New 业务作用：在任何资源 I/O 前检查组件重名、缺失依赖和依赖环并冻结顺序。
// 参数说明：
// - components：应用所有启用的组件；未列出的组件不会初始化。
// 返回：尚未启动的应用；非法计划不执行任何回调。
func New(components ...Component) (application *Application, result error) {
	defer func() {
		observePlanResult(len(components), result)
	}()
	assembled, discoveryStartup, err := assembleDiscoveryRegistrations(components)
	if err != nil {
		return nil, err
	}
	components = assembled
	byName := make(map[string]Component, len(components))
	for _, component := range components {
		// 相同声明可构建不同应用，每份计划必须绑定自己的分区控制权和停机路径。
		if component.partitionPlan != nil {
			component = component.partitionPlan.bind(component)
		}
		if component.discoveryRuntime != nil && component.Name != DiscoveryRuntimeComponent {
			return nil, ErrDiscoveryRuntime
		}
		if component.Name == "" || strings.TrimSpace(component.Name) != component.Name {
			return nil, fmt.Errorf("napp: invalid component name %q", component.Name)
		}
		if _, exists := byName[component.Name]; exists {
			return nil, fmt.Errorf("napp: duplicate component %q", component.Name)
		}
		component.Dependencies = append([]string(nil), component.Dependencies...)
		byName[component.Name] = component
	}
	discoveryStartup = collectExplicitDiscoveryStartup(byName, discoveryStartup)
	var plan []Component
	visited := make(map[string]uint8)
	var visit func(string) error
	visit = func(name string) error {
		component, exists := byName[name]
		if !exists {
			return fmt.Errorf("napp: missing dependency %q", name)
		}
		if visited[name] == 1 {
			return fmt.Errorf("napp: dependency cycle at %q", name)
		}
		if visited[name] == 2 {
			return nil
		}
		visited[name] = 1
		seen := make(map[string]bool)
		for _, dependency := range component.Dependencies {
			if seen[dependency] {
				return fmt.Errorf("napp: duplicate dependency %q in %q", dependency, name)
			}
			seen[dependency] = true
			if err := visit(dependency); err != nil {
				return err
			}
		}
		visited[name] = 2
		plan = append(plan, component)
		return nil
	}
	for _, component := range components {
		if err := visit(component.Name); err != nil {
			return nil, err
		}
	}
	for _, component := range plan {
		if listener := component.httpListener; listener != nil {
			// 在授权目录能够安装覆盖、监听能够绑定端口之前，拒绝互不相符的外部路径。
			authority := byName[listener.options.AuthorizationOwner].httpAuthorization
			if err := listener.validateAuthorizationMount(authority); err != nil {
				return nil, err
			}
		}
	}
	if runtime := byName[DiscoveryRuntimeComponent].discoveryRuntime; runtime != nil {
		// 只有通过完整图校验的应用可取得原组件的准备和关闭职责，拒绝者不会进入其收尾路径。
		if !runtime.claimed.CompareAndSwap(false, true) {
			return nil, ErrDiscoveryRuntimeOwned
		}
	}
	id := applicationSequence.Add(1)
	logger := newApplicationLogger(id)
	application = &Application{
		plan: plan,
		gate: &Gate{
			activated: make(chan struct{}),
			listening: make(chan struct{}),
			logger:    logger,
		},
		directory: &directory{
			entries:       make(map[resourceKey]resourceEntry),
			applicationID: id,
		},
		released:         make(map[string]bool),
		startupDone:      make(chan struct{}),
		stopRequested:    make(chan struct{}),
		id:               id,
		logger:           logger,
		observations:     make([]componentObservation, len(plan)),
		discoveryStartup: discoveryStartup,
	}
	if len(discoveryStartup) != 0 {
		application.discoveryChanged = make(chan struct{}, 1)
	}
	// 目录内的运行期owner只能把关键失败交回原应用，不能按名称或外部回调切换停止权威。
	application.directory.application = application
	return application, nil
}

// Gate 业务作用：提供属于本代应用的共享业务准入，供执行器和监听器绑定。
// 参数说明: 无。
// 返回：固定门禁；同名新应用不会重新开放旧门禁。
func (a *Application) Gate() *Gate {
	return a.gate
}

// Start 业务作用：按依赖准备并启动全部组件，成功后才开放一次共享准入。
// 参数说明：
// - ctx：整个启动的取消与期限；不是后台业务的永久运行 context。
// 返回：成功表示全部Start完成；失败触发逆序回收。启动栈异常退出同样在全部defer实际退出后交接回收，Goexit及未转为阶段错误的panic保留原语义，期限耗尽不解除剩余责任。
func (a *Application) Start(ctx context.Context) error {
	a.mu.Lock()
	if a.started {
		a.mu.Unlock()
		return a.rejectStart(ErrStarted)
	}
	if a.stopping {
		a.mu.Unlock()
		return a.rejectStart(ErrClosed)
	}
	a.started = true
	a.mu.Unlock()
	published, returned := false, false
	defer func() {
		if !returned {
			// 最后一个defer才解除startupDone，任何启动诊断异常都不能跳过实际退出或遗失已准备资源。
			defer func() {
				if !published {
					a.mu.Lock()
					close(a.startupDone)
					a.mu.Unlock()
				}
			}()
			if a.startupFacade {
				// 固定Service/Batch门面已经拥有原运行栈的异常收尾；由它保留自身panic/Goexit首因，不能被内层通用错误抢先替换。
				return
			}
			a.mu.Lock()
			truncated := a.failures.add(ErrStartupInterrupted)
			a.mu.Unlock()
			// 独立应用没有外层运行owner，必须先保护并交接唯一回收，再输出固定诊断。
			a.beginStopReason(StopStartupFailure, ErrStartupInterrupted)
			_ = nalog.Diagnostic(nalog.LevelError, "napp", "startup_interrupted", "abnormal_exit", slog.Uint64("owner_id", a.id))
			a.observeFailureHistory(truncated)
		}
	}()
	// 建立派生context会执行宿主方法，必须放在应用锁外；同期停止先保留取消意图，派生完成后立即复验。
	startup, cancel := context.WithCancel(ctx)
	defer cancel()
	a.mu.Lock()
	a.startCancel = cancel
	stopping := a.stopping
	a.mu.Unlock()
	if stopping {
		cancel()
	}
	a.logger.Info("application startup started", "operation", "startup", "components", len(a.plan))
	err := a.startPlan(startup)
	a.mu.Lock()
	truncated := a.failures.add(err)
	a.mu.Unlock()
	a.observeFailureHistory(truncated)
	// 原启动正文与诊断全部退出后才允许逆序清理，后续仅是对同一关闭责任的观察。
	a.mu.Lock()
	close(a.startupDone)
	published = true
	a.mu.Unlock()
	if err != nil {
		// 回收不使用已经取消的启动 context；调用者只限制观察时间，资源仍归原 owner。
		var attempt <-chan struct{}
		if startup.Err() == context.DeadlineExceeded {
			attempt = a.beginStartupDeadline(err)
		} else {
			attempt = a.beginStopReason(StopStartupFailure, err)
		}
		if deadline, limited := a.shutdownContext().Deadline(); limited {
			// 失败启动自身的收尾观察也消费原停机期限，不能继续借用更长的启动预算等待Close。
			observation, cancelObservation := context.WithDeadline(ctx, deadline)
			defer cancelObservation()
			result := a.waitStopAttempt(observation, attempt)
			returned = true
			return result
		}
		result := a.waitStopAttempt(ctx, attempt)
		returned = true
		return result
	}
	returned = true
	return nil
}

// startPlan 业务作用：执行冻结启动计划并在每个可能失败的阶段之后复验启动资格。
// 参数说明：
// - ctx：可被关闭请求取消的总启动 context。
// 返回：准备、启动或最终准入错误，不隐藏部分初始化责任。
func (a *Application) startPlan(ctx context.Context) error {
	defer func() {
		// 任一阶段提前失败时，也不再保留只用于最后发布的连接保护入口。
		a.mu.Lock()
		a.startupGuards = nil
		a.mu.Unlock()
	}()
	for i, component := range a.plan {
		if err := ctx.Err(); err != nil {
			return err
		}
		a.mu.Lock()
		a.prepared = i + 1
		a.mu.Unlock()
		scope := a.directory.scope(component, a.gate, i)
		prepareOwner := scope.owner
		err := a.runPhase(i, stagePrepare, func() error {
			// 原owner先结束准备权限再冻结登记和发布阶段日志，公开Scope重赋也不能重新取得路由绑定资格。
			defer func() {
				prepareOwner.prepareClosed.Store(true)
				scope.freeze()
			}()
			if component.Prepare != nil {
				return component.Prepare(ctx, scope)
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	for i, component := range a.plan {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := a.runPhase(i, stageStart, func() error {
			if component.Start != nil {
				return component.Start(ctx)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	if len(a.discoveryStartup) != 0 || a.grpcRegistrationStartup {
		// 启动探测需要真实监听，但必需注册的当前证据齐备前只授予框架传输权。
		if err := a.gate.enableTransport(); err != nil {
			return err
		}
		return a.waitDiscoveryStartup(ctx)
	}
	return a.publishStartupAdmission(ctx, nil)
}

// Shutdown 业务作用：先撤销全局准入，再持续排干和关闭；多次调用可观察同一关闭责任。
// 参数说明：
// - ctx：本次等待的总期限，不为各组件重新创建预算。
// 返回：有限历史错误集合，或本次等待错误；超时不会提前关闭依赖，历史省略由 ErrFailureHistoryTruncated 表达。
func (a *Application) Shutdown(ctx context.Context) error {
	return a.waitStopAttempt(ctx, a.beginStop())
}

// waitStopAttempt 业务作用：观察已经登记的同一收尾尝试，不在本次观察中自动重试已失败的资源关闭。
// 参数说明：
// - ctx：当前观察期限，不取消后台真实排干。
// - attempt：本次共享收尾尝试的通知。
// 返回：该次尝试结束后的有界历史错误，或观察超时与当时历史；完成优先于同时可见的取消。
func (a *Application) waitStopAttempt(ctx context.Context, attempt <-chan struct{}) error {
	select {
	case <-attempt:
		return a.Snapshot().Err
	case <-ctx.Done():
		// 同时可见完成与取消时保留真实终态，避免把已经完成的关闭记成仍在等待。
		select {
		case <-attempt:
			return a.Snapshot().Err
		default:
		}
		a.observeShutdownWait(ctx.Err())
		return errors.Join(ctx.Err(), a.Snapshot().Err)
	}
}

// Fail 业务作用：关键后台 owner 失效时立即撤销业务准入并登记持续关闭责任。
// 参数说明：
// - cause：关键任务的确定失败原因；nil 不产生状态变化。
// 返回：不等待自身任务退出，避免关键任务等待自己的排干；记录受 FailureHistoryLimit 限制，日志包含在调用责任内。
func (a *Application) Fail(cause error) {
	if cause == nil {
		return
	}
	truncated := a.recordFailure(cause)
	a.beginStopReason(StopCriticalFailure, cause)
	a.observeFailureHistory(truncated)
	decision := a.criticalFault.Failure()
	if decision.Emit {
		a.logger.Error("critical application owner failed",
			"operation", "critical_failure",
			"reason", lifecycleReason(cause),
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
}

// beginStop 业务作用：线性化同一 owner 的停止请求，最多保留一个后台收尾过程。
// 参数说明: 无。
// 返回：本次真实收尾或保留失败责任后的通知，不创建逐等待者后台任务。
func (a *Application) beginStop() <-chan struct{} {
	return a.beginStopReason(StopRequested, nil)
}

// stopPlan 业务作用：保持资源 owner 直到真实排干，任何不确定排干错误均保留依赖。
// 参数说明：
// - attempt：本次关闭观察通道，完成后可对未排干的组件再次发起观察。
// 返回：成功关闭或保留失败责任；不因外部等待者取消而放弃工作。
func (a *Application) stopPlan(attempt chan struct{}) {
	<-a.startupDone
	a.mu.Lock()
	var plan []int
	for index, component := range a.plan[:a.prepared] {
		if !a.released[component.Name] {
			plan = append(plan, index)
		}
	}
	a.mu.Unlock()
	failed := false
	defer func() {
		a.mu.Lock()
		a.stopAttempt = nil
		close(attempt)
		cancel := a.shutdownCancel
		closed := a.closed
		a.mu.Unlock()
		// 完成通知先于计时器释放，观察者不会把已经完成的关闭误记为预算取消。
		if closed && cancel != nil {
			cancel()
		}
	}()
	if a.shutdownTasks != nil {
		// 早期启动失败可能尚未进入收尾组件，仍须收回其登记及终态日志责任，不能永久留下待执行项。
		if err := a.shutdownTasks.closeUnprepared(); err != nil {
			a.observeFailureHistory(a.recordFailure(err))
			return
		}
	}
	for i := len(plan) - 1; i >= 0; i-- {
		component := a.plan[plan[i]]
		err := a.runPhase(plan[i], stageStop, func() error {
			if component.StopAdmission != nil {
				component.StopAdmission()
			}
			return nil
		})
		if err != nil {
			failed = true
			a.observeFailureHistory(a.recordFailure(err))
		}
	}
	// 停止所有生产者之后再排干；任何失败都不授予关闭其依赖的资格。
	if failed {
		return
	}
	for i := len(plan) - 1; i >= 0; i-- {
		component := a.plan[plan[i]]
		err := a.runPhase(plan[i], stageDrain, func() error {
			if component.Drain != nil {
				return component.Drain(a.shutdownContext())
			}
			return nil
		})
		if err != nil {
			a.observeFailureHistory(a.recordFailure(err))
			return
		}
	}
	for i := len(plan) - 1; i >= 0; i-- {
		component := a.plan[plan[i]]
		// 借用句柄可能仍在收尾，先撤销新借用并等已有借用结束，再关闭物理资源。
		a.directory.retire(component.Name)
		err := a.runPhase(plan[i], stageClose, func() error {
			if component.Close != nil {
				return component.Close()
			}
			return nil
		})
		if err != nil {
			// 物理关闭失败不证明 owner 已退出，保留它及尚未关闭的依赖以便再次收尾。
			a.observeFailureHistory(a.recordFailure(err))
			return
		}
		a.mu.Lock()
		a.released[component.Name] = true
		a.mu.Unlock()
	}
	a.mu.Lock()
	totalFailures, droppedFailures := a.failures.total, a.failures.dropped
	a.mu.Unlock()
	decision := a.waitFault.Recovery()
	a.logger.Info("application shutdown completed",
		"operation", "shutdown_complete",
		"had_errors", totalFailures != 0,
		"failures", totalFailures,
		"dropped_failures", droppedFailures,
		"history_suppressed", a.historyFault.Snapshot().Suppressed,
		"suppressed", decision.Suppressed,
		"event_sequence", decision.Sequence,
		"critical_suppressed", a.criticalFault.Snapshot().Suppressed,
	)
	a.mu.Lock()
	// 整组资源和终态日志已经退出，只读监听观察才可报告应用的历史终态。
	a.closed = true
	finalState := HTTPServerClosed
	if a.failures.total != 0 || a.stopReason == StopStartupFailure || a.stopReason == StopCriticalFailure {
		finalState = HTTPServerFailed
	}
	a.gate.terminal.Store(uint32(finalState))
	a.mu.Unlock()
}

// Snapshot 业务作用：公开当前生命周期与显式动态依赖共同决定的就绪状态，以及尚未释放的资源责任。
// 参数说明: 无。
// 返回：独立报告和有界错误集合；Pending 非空时不能声称停机完成，省略计数不会因成功关闭清零。
func (a *Application) Snapshot() Report {
	a.mu.Lock()
	defer a.mu.Unlock()
	report := Report{
		OwnerID:          a.id,
		Ready:            a.gate.Ready() && (a.readiness == nil || a.readiness.readinessReady()) && (a.initializerReadiness == nil || a.initializerReadiness.readinessReady()),
		Closed:           a.closed,
		Err:              a.failures.snapshot(),
		Failures:         a.failures.total,
		DroppedFailures:  a.failures.dropped,
		StopReason:       a.stopReason,
		StopErr:          a.stopErr,
		Signal:           a.stopSignal,
		ShutdownDeadline: a.shutdownDeadline,
	}
	for _, component := range a.plan[:a.prepared] {
		if !a.released[component.Name] {
			report.Pending = append(report.Pending, component.Name)
		}
	}
	return report
}

// phase 业务作用：为生命周期失败保留组件和阶段身份，panic 不越过资源回收边界。
// 参数说明：
// - name：当前组件的稳定名称。
// - stage：当前生命周期阶段。
// - action：该阶段的同步动作。
// 返回：带阶段上下文的错误；包含旧nil语义的panic也转为固定阶段失败，不展开panic文本，Goexit继续沿原栈退出。
func phase(name, stage string, action func() error) (err error) {
	returned := false
	defer func() {
		_ = recover()
		if !returned {
			err = fmt.Errorf("napp: %s %s: %w", name, stage, errPhasePanic)
		}
	}()
	err = action()
	returned = true
	if err != nil {
		return fmt.Errorf("napp: %s %s: %w", name, stage, err)
	}
	return nil
}
