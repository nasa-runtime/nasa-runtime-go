package napp

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"
	"nasa/nadis"
)

// RedisProxiesInitializer 是命名共享组 Proxy 的固定初始化器身份。
const RedisProxiesInitializer = "redis-proxies"

var (
	// ErrRedisProxyExited 表示本代后台消费者或回收任务真实异常退出。
	ErrRedisProxyExited = errors.New("napp: Redis Proxy worker exited")
	// ErrRedisProxyDrain 表示实际退役已结束，但强停或消费者清理缺少正常证据。
	ErrRedisProxyDrain = errors.New("napp: Redis Proxy drained without complete cleanup evidence")
)

type redisProxyGroup struct {
	app      *Application
	proxies  []*redisProxyBinding
	stopDone chan struct{}
}

type redisProxyBinding struct {
	proxy    *nadis.RunningProxy
	health   ReadinessContributor
	critical bool
	stopping <-chan struct{}
}

// ManagedRedisProxy 提供原 Service 的发布和状态观察，关闭权由原应用持有。
type ManagedRedisProxy struct {
	gate   *Gate
	handle Handle[*redisProxyBinding]
}

// Initializer 业务作用：在默认 redis 来源组件上准备命名 Proxy 的共享组、路由和原 Service 许可。
// 参数说明：
// - handlers：按计划名称索引的确切主题事件处理器。
// 返回：Service 初始化器；路由、来源或计划不完整时报错。
func (p *RedisProxiesPlan) Initializer(handlers map[string]map[nadis.ProxyRoute]nadis.ProxyHandler) (Initializer, error) {
	return p.InitializerWithRedisSource("redis", handlers)
}

// InitializerWithRedisSource 业务作用：冻结宿主实际来源组件和全部启用 Proxy 的事件目录。
// 参数说明：
// - source：指定原 RedisSources 组件的确切身份。
// - handlers：每个启用 Proxy 绑定一至 256 个明确路由。
// 返回：可装配的 Service 声明。缺少处理器、无效键或额外名称在建组前拒绝。
func (p *RedisProxiesPlan) InitializerWithRedisSource(source string, handlers map[string]map[nadis.ProxyRoute]nadis.ProxyHandler) (Initializer, error) {
	if p == nil || p.specs == nil || !validNamedStoreSource(source) || len(handlers) != len(p.specs) {
		return Initializer{}, ErrRedisProxiesPlan
	}
	specs := slices.Clone(p.specs)
	streams := slices.Clone(p.streamGroups)
	frozen := make(map[string]map[nadis.ProxyRoute]nadis.ProxyHandler, len(specs))
	for _, spec := range specs {
		routes := handlers[spec.name]
		if len(routes) < 1 || len(routes) > 256 {
			return Initializer{}, ErrRedisProxiesPlan
		}
		for route, handler := range routes {
			if route.Topic == "" || route.Event == "" || !utf8.ValidString(route.Topic) || !utf8.ValidString(route.Event) || handler == nil {
				return Initializer{}, ErrRedisProxiesPlan
			}
		}
		frozen[spec.name] = maps.Clone(routes)
	}
	kind := OneShotInitializer
	if len(specs) != 0 {
		kind = HostedInitializer
	}
	return Initializer{
		Name: RedisProxiesInitializer,
		Kind: kind,
		Initialize: func(ctx context.Context, scope *Scope) error {
			if len(specs) == 0 {
				return nil
			}
			return installRedisProxies(ctx, scope, source, specs, streams, frozen)
		},
	}, nil
}

// installRedisProxies 业务作用：在任何新建组动作前验证全部物理来源和原协议域，接管同代后台任务。
// 参数说明：
// - ctx：原应用准备预算。
// - scope：本次初始化的真实资源登记范围。
// - ownerName：已经拥有来源配置的原组件名称。
// - specs：全部启用计划。
// - streams：同代普通 Stream 的分组声明。
// - handlers：已经按名称验证冻结的事件目录。
// 返回：成功时所有固定计划已经准备；部分失败由同一应用排干后释放来源。
func installRedisProxies(ctx context.Context, scope *Scope, ownerName string, specs []redisProxySpec,
	streams []redisGroupDeclaration, handlers map[string]map[nadis.ProxyRoute]nadis.ProxyHandler) error {
	handle, err := Lookup[RedisSources](scope, ownerName, RedisSourcesResource)
	if err != nil {
		return err
	}
	group := &redisProxyGroup{
		app:     scope.directory.application,
		proxies: make([]*redisProxyBinding, 0, len(specs)),
	}
	// 先登记关闭权，再准备可能长时间存在的原共享组后台。
	if err := RegisterInitializerCleanup(scope, "redis-proxy-group", group.close); err != nil {
		return err
	}
	err = handle.Use(ctx, func(resource RedisSources) error {
		owner, ok := resource.(*redisSourcesOwner)
		if !ok || owner == nil || owner.application.Load() != group.app {
			return ErrRedisProxiesPlan
		}
		domains := redisGroupDomains(owner, streams)
		sources := make([]redis.UniversalClient, len(specs))
		for index, spec := range specs {
			client, err := redisConsumerSource(owner, spec.group.source)
			if err != nil {
				return err
			}
			domain := redisGroupDomain{
				client: client,
				stream: spec.group.stream,
				group:  spec.group.group,
			}
			if _, conflict := domains[domain]; conflict {
				// 共用远端组会令两套信封和 PEL 处置互相吞掉消息，必须在实际 Redis 动作前拒绝。
				return ErrRedisProxiesPlan
			}
			sources[index] = client
		}
		for index, spec := range specs {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := group.install(ctx, scope, sources[index], spec, handlers[spec.name]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	group.stopDone = make(chan struct{})
	go group.observeStopping()
	return nil
}

// redisGroupDomains 业务作用：将相邻处理协议的分组关联到应用冻结的原物理来源，用于接管冲突检查。
// 参数说明：
// - owner：实际持有应用 Redis 来源与别名的组件。
// - groups：原配置声明的消费协议域。
// 返回：已经能够定位原客户端的精确域集合。
func redisGroupDomains(owner *redisSourcesOwner, groups []redisGroupDeclaration) map[redisGroupDomain]struct{} {
	domains := make(map[redisGroupDomain]struct{}, len(groups))
	for _, group := range groups {
		client, err := redisConsumerSource(owner, group.source)
		if err == nil {
			domains[redisGroupDomain{
				client: client,
				stream: group.stream,
				group:  group.group,
			}] = struct{}{}
		}
	}
	return domains
}

// install 业务作用：在已核对来源准备原组和后台任务，直到共享应用开放才开始领取。
// 参数说明：
// - ctx：真实建组和本次登记期限。
// - scope：业务和监督资源的确切登记入口。
// - client：实际选定的固定 Redis 来源。
// - spec：确切配置名称及运行边界。
// - handlers：原计划的固定处理器。
// 返回：发布活动监督与同代业务能力后成功，任何失败继续沿原关闭栈回收。
func (g *redisProxyGroup) install(ctx context.Context, scope *Scope, client redis.UniversalClient, spec redisProxySpec,
	handlers map[nadis.ProxyRoute]nadis.ProxyHandler) error {
	prepared, err := nadis.PrepareProxy(ctx, client, spec.group.stream, spec.group.group, spec.config, spec.offset)
	if err != nil {
		return err
	}
	// 应用和实际消费者共用许可，准备组不等于已经取得读、回收或发布业务权。
	runtime, err := prepared.Start(nadis.ProxyStartOptions{
		Handlers:   handlers,
		Activation: g.app.gate.Activation(),
	})
	if err != nil {
		return err
	}
	binding := &redisProxyBinding{
		proxy:    runtime,
		critical: spec.critical,
		stopping: g.app.Stopping(),
	}
	g.proxies = append(g.proxies, binding)
	if err := binding.prepareHealth(scope, spec.name); err != nil {
		return err
	}
	return RegisterInitializerResource(scope, spec.name, binding)
}

// prepareHealth 业务作用：在共享就绪表中登记原任务证据，并在关键实例最后开闸前复验。
// 参数说明：
// - scope：原 Hosted 阶段登记权限。
// - name：启用的确切资源名称。
// 返回：同代健康任务和适用的接流保护均已纳入应用时成功。
func (b *redisProxyBinding) prepareHealth(scope *Scope, name string) error {
	identity := "redis-proxy:" + name
	health, err := registerInitializerReadiness(scope, identity, validResourceName(identity), ReadinessPolicy{
		AffectsReady:      b.critical,
		FailureThreshold:  1,
		RecoveryThreshold: 1,
		StaleAfter:        15 * time.Second,
	})
	if err != nil {
		return err
	}
	b.health = health
	if err := health.Observe(DependencyReady, ReadinessHealthy); err != nil {
		return err
	}
	role := BackgroundTask
	if b.critical {
		role = CriticalTask
		if err := stageStartupGuard(scope, b.guardActivation); err != nil {
			return err
		}
	}
	return StageInitializerTask(scope, InitializerTask{
		Name: identity,
		Role: role,
		Factory: func(context.Context) (func(context.Context) error, error) {
			return b.observe, nil
		},
	})
}

// guardActivation 业务作用：在所有原消费者与回收任务仍完整时，允许当前 Service 完成接流内存发布。
// 参数说明：
// - publish：调用下一项保护或原门禁的短同步动作。
// 返回：继续原发布；关键任务缺席时拒绝并撤销观察。
func (b *redisProxyBinding) guardActivation(publish func() error) error {
	entered := false
	err := b.proxy.WithRunning(func() error {
		entered = true
		// 将同一次任务存活证明保持到最终接流，不能使用已经退役的准备证据。
		b.health.refreshReadinessEvidence(DependencyReady, ReadinessHealthy)
		return publish()
	})
	if !entered {
		b.health.refreshReadinessEvidence(DependencyNotReady, ReadinessUnavailable)
	}
	return err
}

// observe 业务作用：复验原 Proxy 的实际消费和回收责任；关键异常时撤销 Service 准入。
// 参数说明：
// - ctx：当前应用监督的停止范围。
// 返回：工整停机为 nil，运行期间关键任务异常时报告固定原因。
func (b *redisProxyBinding) observe(ctx context.Context) error {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for ctx.Err() == nil {
		state := b.proxy.Observation()
		select {
		case <-b.stopping:
			return nil
		default:
		}
		if !state.Closing && !state.Stop.Failed && !state.Stop.Terminated {
			if err := b.health.Observe(DependencyReady, ReadinessHealthy); err != nil {
				return err
			}
		} else if b.critical {
			// 单个原任务异常后不能再授权当前物理组工作，关键实例使应用撤销接流。
			_ = b.health.Observe(DependencyNotReady, ReadinessUnavailable)
			return ErrRedisProxyExited
		} else if err := b.health.Observe(DependencyDegraded, ReadinessDegraded); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-b.stopping:
			return nil
		case <-tick.C:
		}
	}
	return nil
}

// observeStopping 业务作用：宿主开始止流后立即永久关闭原发布、领取和回收准入。
// 参数说明：无。
// 返回：全部原任务已收到共同停止的通知。
func (g *redisProxyGroup) observeStopping() {
	defer close(g.stopDone)
	<-g.app.Stopping()
	g.stopProxies(g.app.Snapshot().ShutdownDeadline)
}

// stopProxies 业务作用：将宿主实际截止发给每个 Proxy，原本地期限仍可更早生效。
// 参数说明：
// - deadline：原宿主的共享结束时间，零值沿领域预算。
// 返回：新 Proxy 工作均已收口，实际源依赖由排干阶段保留。
func (g *redisProxyGroup) stopProxies(deadline time.Time) {
	for _, binding := range g.proxies {
		// 所有入口先收口，任意一个慢消费者都不能延迟其它物理来源的撤权。
		binding.proxy.BeginShutdownUntil(deadline)
	}
}

// close 业务作用：等待已经接纳的消费者、回收、发布及原清理真实完成后释放 Redis 依赖。
// 参数说明：
// - ctx：宿主同一关闭预算。
// 返回：观察超时保留原连接责任。实际退出后的强停或清理失败作为原应用失败记录。
func (g *redisProxyGroup) close(ctx context.Context) error {
	deadline, _ := ctx.Deadline()
	g.stopProxies(deadline)
	for _, binding := range g.proxies {
		report, err := binding.proxy.Wait(ctx)
		if err != nil {
			return err
		}
		var failure error
		if report.Failed {
			failure = ErrRedisProxyExited
		} else if report.Forced || report.Cleanup != nadis.ProxyCleanupComplete && report.Cleanup != nadis.ProxyCleanupPending {
			failure = ErrRedisProxyDrain
		}
		if failure != nil && !errors.Is(g.app.Snapshot().Err, failure) {
			// 本地实际任务已经终结才释放依赖，远端不确定的清理证据仍保留在失败历史。
			g.app.observeFailureHistory(g.app.recordFailure(failure))
		}
	}
	if g.stopDone != nil {
		select {
		case <-g.stopDone:
		case <-ctx.Done():
			select {
			case <-g.stopDone:
			default:
				return ctx.Err()
			}
		}
	}
	return nil
}

// RedisProxy 业务作用：按启动冻结的名称取得当前开放 Service 的原 Proxy 发布句柄。
// 参数说明：
// - name：当前 Service 启用的确切计划身份。
// 返回：同代业务能力。缺名或停机时拒绝取得。
func (a *Application) RedisProxy(name string) (*ManagedRedisProxy, error) {
	if !validNamedStoreName(name) {
		return nil, ErrResourceInvalid
	}
	handle, err := lookupReadyInitializerHandle[*redisProxyBinding](a, RedisProxiesInitializer, name)
	if err != nil {
		return nil, err
	}
	return &ManagedRedisProxy{
		gate:   a.gate,
		handle: handle,
	}, nil
}

// LookupRedisProxy 业务作用：在显式声明依赖的阶段预先绑定同代 Proxy 句柄。
// 参数说明：
// - scope：原初始化器的权限范围，须依赖 RedisProxiesInitializer。
// - name：确切启用资源名。
// 返回：只有应用开放后才可发布的同代句柄，查找失败不授予其它来源。
func LookupRedisProxy(scope *Scope, name string) (*ManagedRedisProxy, error) {
	if !validNamedStoreName(name) {
		return nil, ErrResourceInvalid
	}
	handle, err := LookupInitializerResource[*redisProxyBinding](scope, RedisProxiesInitializer, name)
	if err != nil {
		return nil, err
	}
	return &ManagedRedisProxy{
		gate:   scope.gate,
		handle: handle,
	}, nil
}

// Publish 业务作用：用当前应用的同代资源权限发出一次实际 Proxy 消息。
// 参数说明：
// - ctx：调用者实际编码和 Redis 写入范围。
// - topic：业务主题。
// - event：主题内事件。
// - data：序列化进入信封的业务值。
// 返回：确切 Redis 条目 ID 或原失败。未开放或已关闭时明确拒绝发送。
func (p *ManagedRedisProxy) Publish(ctx context.Context, topic, event string, data any) (string, error) {
	if p == nil || p.gate == nil || !p.gate.Ready() {
		return "", &nadis.NedisError{
			Kind:    nadis.KindNotExecuted,
			Msg:     "受管 Proxy 尚未开放或已经关闭",
			Wrapped: ErrClosed,
		}
	}
	entered := false
	var id string
	err := p.handle.Use(ctx, func(binding *redisProxyBinding) error {
		if !p.gate.Ready() {
			return ErrClosed
		}
		entered = true
		var err error
		id, err = binding.proxy.Publish(ctx, topic, event, data)
		return err
	})
	if !entered {
		return "", &nadis.NedisError{
			Kind:    nadis.KindNotExecuted,
			Msg:     "当前应用未接纳 Proxy 发布",
			Wrapped: err,
		}
	}
	return id, err
}

// Observation 业务作用：读取原 Proxy 的本地处理活动及真正退出报告。
// 参数说明：无。
// 返回：已取得句柄的原任务快照，退出后仍能读取，不发 Redis 命令。
func (p *ManagedRedisProxy) Observation() nadis.ProxyObservation {
	if p == nil || p.handle.value == nil {
		return nadis.ProxyObservation{}
	}
	return p.handle.value.proxy.Observation()
}
