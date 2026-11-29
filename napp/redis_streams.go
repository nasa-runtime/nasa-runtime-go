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

// RedisStreamsInitializer 是应用命名普通 Redis Stream 的固定初始化器身份。
const RedisStreamsInitializer = "redis-streams"

// ErrRedisStreamExited 表示某个受管普通 Stream 后台任务已经异常退出。
var ErrRedisStreamExited = errors.New("napp: Redis Stream worker exited")

type redisStreamGroup struct {
	app      *Application
	streams  []*redisStreamBinding
	stopDone chan struct{}
}

type redisStreamBinding struct {
	stream   *nadis.StreamSubscription
	health   ReadinessContributor
	critical bool
	stopping <-chan struct{}
}

type redisGroupDomain struct {
	client redis.UniversalClient
	stream string
	group  string
}

type redisConsumerIdentity struct {
	domain   redisGroupDomain
	consumer string
}

// ManagedRedisStream 仅提供同代普通 Stream 的本地观察。消费与停止由原应用管理。
type ManagedRedisStream struct {
	handle Handle[*redisStreamBinding]
}

// Initializer 业务作用：为 Service 的启用普通 Stream 登记固定处理器，默认借用原 redis 组件。
// 参数说明：
// - handlers：按确切计划名和事件字段名索引的业务处理器。
// 返回：可装配的 Service 初始化器。名称缺失、重复归属或超额处理器拒绝准备。
func (p *RedisStreamsPlan) Initializer(handlers map[string]map[string]nadis.StreamHandler) (Initializer, error) {
	return p.InitializerWithRedisSource("redis", handlers)
}

// InitializerWithRedisSource 业务作用：固定实际来源组件、命名消费计划与业务事件目录。
// 参数说明：
// - owner：提供原 RedisSources 的确切组件名称。
// - handlers：每个启用计划自己的确切事件目录，单项一至 256 个处理器。
// 返回：启用消费使用 Hosted 初始声明；配置缺失或多余处理器在连接前拒绝。
func (p *RedisStreamsPlan) InitializerWithRedisSource(owner string, handlers map[string]map[string]nadis.StreamHandler) (Initializer, error) {
	if p == nil || p.specs == nil || !validNamedStoreSource(owner) || len(handlers) != len(p.specs) {
		return Initializer{}, ErrRedisStreamsPlan
	}
	specs := slices.Clone(p.specs)
	proxies := slices.Clone(p.proxyGroups)
	frozen := make(map[string]map[string]nadis.StreamHandler, len(specs))
	for _, spec := range specs {
		routes := handlers[spec.name]
		if len(routes) < 1 || len(routes) > 256 {
			return Initializer{}, ErrRedisStreamsPlan
		}
		for event, handler := range routes {
			if !utf8.ValidString(event) || handler == nil {
				return Initializer{}, ErrRedisStreamsPlan
			}
		}
		frozen[spec.name] = maps.Clone(routes)
	}
	kind := OneShotInitializer
	if len(specs) != 0 {
		kind = HostedInitializer
	}
	return Initializer{
		Name: RedisStreamsInitializer,
		Kind: kind,
		Initialize: func(ctx context.Context, scope *Scope) error {
			if len(specs) == 0 {
				return nil
			}
			return installRedisStreams(ctx, scope, owner, specs, proxies, frozen)
		},
	}, nil
}

// installRedisStreams 业务作用：在原来源上准备命名消费，先核对共享组协议再获取任何 Redis 副作用。
// 参数说明：
// - ctx：原应用准备期限。
// - scope：同代初始化权限与共同激活许可。
// - ownerName：原 Redis 来源组件名。
// - specs：全量已经校验的启用消费计划。
// - proxies：同快照需要排除交叉消费的 Proxy 组声明。
// - handlers：原事件目录，已与启用计划逐项匹配。
// 返回：全部实际任务准备完成时成功；错误时已经登记的任务继续由应用回滚。
func installRedisStreams(ctx context.Context, scope *Scope, ownerName string, specs []redisStreamSpec,
	proxies []redisGroupDeclaration, handlers map[string]map[string]nadis.StreamHandler) error {
	handle, err := Lookup[RedisSources](scope, ownerName, RedisSourcesResource)
	if err != nil {
		return err
	}
	group := &redisStreamGroup{
		app:     scope.directory.application,
		streams: make([]*redisStreamBinding, 0, len(specs)),
	}
	// 清理责任在每个真实独占连接启动前登记，部分准备错误不会遗留原消费权。
	if err := RegisterInitializerCleanup(scope, "redis-stream-group", group.close); err != nil {
		return err
	}
	err = handle.Use(ctx, func(resource RedisSources) error {
		owner, ok := resource.(*redisSourcesOwner)
		if !ok || owner == nil || owner.application.Load() != group.app {
			return ErrRedisStreamsPlan
		}
		sources, err := resolveRedisStreamSources(owner, specs, proxies)
		if err != nil {
			return err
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

// redisConsumerSource 业务作用：从原应用已准备的来源取得可定位实际连接的固定客户端身份。
// 参数说明：
// - owner：同代真实来源持有者。
// - name：确切配置来源或默认引用。
// 返回：原单机或 Cluster 客户端。缺源或无物理身份时返回错误。
func redisConsumerSource(owner *redisSourcesOwner, name string) (redis.UniversalClient, error) {
	_, binding, exists := owner.resolveSource(name)
	if !exists {
		return nil, ErrRedisSource
	}
	switch binding.Client.(type) {
	case *redis.Client, *redis.ClusterClient:
		return binding.Client, nil
	default:
		return nil, ErrRedisStreamsPlan
	}
}

// resolveRedisStreamSources 业务作用：按实际客户端身份核对同组协议及消费者唯一性。
// 参数说明：
// - owner：负责原来源和别名的同代组件。
// - specs：启动命名普通 Stream。
// - proxies：同一快照启用的 Proxy 组。
// 返回：顺序对应的实际来源。相同消费身份或普通 Stream 与 Proxy 域重叠时拒绝接管。
func resolveRedisStreamSources(owner *redisSourcesOwner, specs []redisStreamSpec, proxies []redisGroupDeclaration) ([]redis.UniversalClient, error) {
	domains := make(map[redisGroupDomain]struct{}, len(proxies))
	for _, proxy := range proxies {
		client, err := redisConsumerSource(owner, proxy.source)
		if err == nil {
			domains[redisGroupDomain{
				client: client,
				stream: proxy.stream,
				group:  proxy.group,
			}] = struct{}{}
		}
	}
	sources := make([]redis.UniversalClient, len(specs))
	consumers := make(map[redisConsumerIdentity]struct{}, len(specs))
	for index, spec := range specs {
		client, err := redisConsumerSource(owner, spec.group.source)
		if err != nil {
			return nil, err
		}
		sources[index] = client
		if spec.group.group == "" {
			continue
		}
		domain := redisGroupDomain{
			client: client,
			stream: spec.group.stream,
			group:  spec.group.group,
		}
		if _, incompatible := domains[domain]; incompatible {
			// 两种组处理会争用同一个 PEL，必须在建立 consumer 前拒绝混用。
			return nil, ErrRedisStreamsPlan
		}
		identity := redisConsumerIdentity{
			domain:   domain,
			consumer: spec.config.Consumer,
		}
		if _, existing := consumers[identity]; existing {
			return nil, ErrRedisStreamsPlan
		}
		consumers[identity] = struct{}{}
	}
	return sources, nil
}

// install 业务作用：准备一个真实 Stream 并将消费开闸、监督和退出绑定到当前应用。
// 参数说明：
// - ctx：真实连接、建组和准备的期限。
// - scope：同代许可与资源登记范围。
// - client：已核对协议域的实际 Redis 来源。
// - spec：原命名计划。
// - handlers：已冻结的事件处理器。
// 返回：独占任务和健康证据都被应用接管时成功。
func (g *redisStreamGroup) install(ctx context.Context, scope *Scope, client redis.UniversalClient,
	spec redisStreamSpec, handlers map[string]nadis.StreamHandler) error {
	// 独占连接可以建好，原任务在统一发布许可前不能领取或确认业务数据。
	stream, err := nadis.StartStreamSubscription(ctx, client, spec.group.stream, nadis.StreamSubscriptionOptions{
		Config:     &spec.config,
		Handlers:   handlers,
		Activation: g.app.gate.Activation(),
	})
	if err != nil {
		return err
	}
	binding := &redisStreamBinding{
		stream:   stream,
		critical: spec.critical,
		stopping: g.app.Stopping(),
	}
	g.streams = append(g.streams, binding)
	if err := binding.prepareHealth(scope, spec.name); err != nil {
		return err
	}
	return RegisterInitializerResource(scope, spec.name, binding)
}

// prepareHealth 业务作用：登记同一真实消费任务的有限就绪证明、最终启动复验与运行监督。
// 参数说明：
// - scope：受管初始化器的登记范围。
// - name：确切计划名称。
// 返回：应用已接管任务证据和监督时成功。
func (b *redisStreamBinding) prepareHealth(scope *Scope, name string) error {
	identity := "redis-stream:" + name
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

// guardActivation 业务作用：让关键 Stream 的存活复验与共同开闸处于同一受保护顺序。
// 参数说明：
// - publish：执行下一项资源保护或应用最终开放的同步动作。
// 返回：实际任务仍有原权限时执行发布；已退役时阻止整个应用接流。
func (b *redisStreamBinding) guardActivation(publish func() error) error {
	entered := false
	err := b.stream.WithRunning(func() error {
		entered = true
		// 只有原受管任务仍有接纳资格时才续期接流证据。
		b.health.refreshReadinessEvidence(DependencyReady, ReadinessHealthy)
		return publish()
	})
	if !entered {
		b.health.refreshReadinessEvidence(DependencyNotReady, ReadinessUnavailable)
	}
	return err
}

// observe 业务作用：定期复验原 Stream 任务的本地责任，关键退出时使应用停止。
// 参数说明：
// - ctx：本应用监督的停止范围。
// 返回：正常停机为 nil；关键消费任务真实退出报告固定错误。
func (b *redisStreamBinding) observe(ctx context.Context) error {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for ctx.Err() == nil {
		status := b.stream.Observation()
		select {
		case <-b.stopping:
			return nil
		default:
		}
		if status.State == nadis.StreamTaskRunning && !status.Closing {
			if err := b.health.Observe(DependencyReady, ReadinessHealthy); err != nil {
				return err
			}
		} else if b.critical {
			// 背景任务真正退出后撤回 Service 就绪资格，不能继续沿用准备状态。
			_ = b.health.Observe(DependencyNotReady, ReadinessUnavailable)
			return ErrRedisStreamExited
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

// observeStopping 业务作用：当宿主收回应用准入时立即通知所有真实 Stream 回调和读取任务。
// 参数说明：无。
// 返回：全部任务收到停止请求以后发布该观察责任退出。
func (g *redisStreamGroup) observeStopping() {
	defer close(g.stopDone)
	<-g.app.Stopping()
	g.stopStreams()
}

// stopStreams 业务作用：同时发出各原消费者的停止，避免某个慢回调延迟别的组撤回资格。
// 参数说明：无。
// 返回：全部读取和业务入口已经收口，原任务继续承担物理退出。
func (g *redisStreamGroup) stopStreams() {
	for _, binding := range g.streams {
		// 优先取消实际业务上下文，之后再等待真实栈归还。
		binding.stream.BeginShutdown()
	}
}

// close 业务作用：在各原 Redis 来源释放前等待独占连接和事件业务退出。
// 参数说明：
// - ctx：宿主本轮停机的共享预算。
// 返回：全部已经退出后允许依赖释放，超时保留原来源供后续观察。
func (g *redisStreamGroup) close(ctx context.Context) error {
	g.stopStreams()
	for _, binding := range g.streams {
		if err := binding.stream.Wait(ctx); errors.Is(err, nadis.ErrStreamTaskExited) {
			if !errors.Is(g.app.Snapshot().Err, ErrRedisStreamExited) {
				g.app.observeFailureHistory(g.app.recordFailure(ErrRedisStreamExited))
			}
		} else if err != nil {
			return err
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

// RedisStream 业务作用：按已启用的确切名称取得本应用原普通 Stream 的观察入口。
// 参数说明：
// - name：同代准备时冻结的名称。
// 返回：同代运行任务的只读句柄，启动前、缺名或关闭后拒绝取得。
func (a *Application) RedisStream(name string) (*ManagedRedisStream, error) {
	if !validNamedStoreName(name) {
		return nil, ErrResourceInvalid
	}
	handle, err := lookupReadyInitializerHandle[*redisStreamBinding](a, RedisStreamsInitializer, name)
	if err != nil {
		return nil, err
	}
	return &ManagedRedisStream{handle: handle}, nil
}

// Observation 业务作用：读取原命名消费者的本地活动、读取和实际 ACK 观察。
// 参数说明：无。
// 返回：原任务的一致视图，可读取已获句柄的退出状态，不进行 Redis 调用。
func (s *ManagedRedisStream) Observation() nadis.StreamSubscriptionObservation {
	if s == nil || s.handle.value == nil {
		return nadis.StreamSubscriptionObservation{State: nadis.StreamTaskFailed}
	}
	return s.handle.value.stream.Observation()
}
