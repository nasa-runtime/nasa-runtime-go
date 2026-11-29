package napp

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/redis/go-redis/v9"
	"nasa/nadis"
)

// RedisLeadersInitializer 是独立 Redis 命名竞选的 Service 初始化器身份。
const RedisLeadersInitializer = "redis-leaders"

const redisLeaderLockPrefix = "DISTRIBUTED-LOCK:"

type redisLeaderGroup struct {
	app       *Application
	elections []*redisLeaderBinding
	stopDone  chan struct{}
}

type redisLeaderBinding struct {
	election *nadis.Leader
	sources  Handle[RedisSources]
	source   string
	health   ReadinessContributor
}

// ManagedRedisLeader 固定当前 Service 的原 Redis 竞选与排干门禁。
type ManagedRedisLeader struct {
	gate   *Gate
	handle Handle[*redisLeaderBinding]
}

// Initializer 业务作用：在本 Service 启动装配命名竞选，并复用默认的 Redis 组件。
// 参数说明: 无。
// 返回：启用项使用 Hosted 模式。无启用项时不需要 Redis 或常驻任务。
func (p *RedisLeadersPlan) Initializer() (Initializer, error) {
	return p.InitializerWithRedisSource("redis")
}

// InitializerWithRedisSource 业务作用：把全部命名竞选绑定到宿主原有 Redis 来源组件。
// 参数说明：
// - owner：已准备原 RedisSources 的应用组件名称。
// 返回：固定 Service 声明；来源身份或计划非法时拒绝。
func (p *RedisLeadersPlan) InitializerWithRedisSource(owner string) (Initializer, error) {
	if p == nil || p.specs == nil || !validNamedStoreSource(owner) {
		return Initializer{}, ErrRedisLeadersPlan
	}
	specs := slices.Clone(p.specs)
	kind := OneShotInitializer
	if len(specs) != 0 {
		kind = HostedInitializer
	}
	return Initializer{
		Name: RedisLeadersInitializer,
		Kind: kind,
		Initialize: func(ctx context.Context, scope *Scope) error {
			if len(specs) == 0 {
				return nil
			}
			return installRedisLeaders(ctx, scope, owner, specs)
		},
	}, nil
}

// installRedisLeaders 业务作用：准备固定来源上独立的选主循环，集中接管停止和真实排干。
// 参数说明：
// - ctx：实际启动期限。
// - scope：本 Service 初始化和原来源访问权。
// - ownerName：RedisSources 的原组件身份。
// - specs：已验证的确切竞选声明。
// 返回：全部启用项已发布时成功，部分失败继续由已经登记的清理责任退出。
func installRedisLeaders(ctx context.Context, scope *Scope, ownerName string, specs []redisLeaderSpec) error {
	sources, err := Lookup[RedisSources](scope, ownerName, RedisSourcesResource)
	if err != nil {
		return err
	}
	group := &redisLeaderGroup{
		app:       scope.directory.application,
		elections: make([]*redisLeaderBinding, 0, len(specs)),
	}
	// 先固定真实回收责任，再取得任何 Redis 租约，部分初始化也能归还原来源。
	if err := RegisterInitializerCleanup(scope, "redis-leader-elections", group.close); err != nil {
		return err
	}
	err = sources.Use(ctx, func(resource RedisSources) error {
		owner, ok := resource.(*redisSourcesOwner)
		if !ok || owner == nil || owner.application.Load() != group.app {
			return ErrRedisLeadersPlan
		}
		for _, spec := range specs {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := group.install(scope, sources, owner, spec); err != nil {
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

// install 业务作用：在确切 Redis 上竞选并登记独立运行证据，只有本地任期仍有效时才交付业务。
// 参数说明：
// - scope：真实启动能力的登记范围。
// - sources：原 Redis 来源目录及其可排干借用。
// - owner：本应用真实 Redis 客户端的固定所有者。
// - spec：该竞选的名称、源、原锁键和周期。
// 返回：原竞选和非关键健康观察均已登记时成功；缺来源等错误阻止启动。
func (g *redisLeaderGroup) install(scope *Scope, sources Handle[RedisSources], owner *redisSourcesOwner, spec redisLeaderSpec) error {
	sourceName, source, found := owner.resolveSource(spec.source)
	if !found {
		return ErrRedisSource
	}
	identity := "redis-leader:" + spec.name
	health, err := registerInitializerReadiness(scope, identity, validResourceName(identity), ReadinessPolicy{
		FailureThreshold:  1,
		RecoveryThreshold: 1,
		StaleAfter:        15 * time.Second,
	})
	if err != nil {
		return err
	}
	// 仅在原来源已准备且清理责任已接管后启动竞选，不创建新的 Redis 客户端或更换锁域。
	election := nadis.Elect(nadis.NewLocker(source.Client, redisLeaderLockPrefix), spec.key, spec.period)
	binding := &redisLeaderBinding{
		election: election,
		sources:  sources,
		source:   sourceName,
		health:   health,
	}
	g.elections = append(g.elections, binding)
	if err := binding.refreshReadiness(); err != nil {
		return err
	}
	if err := StageInitializerTask(scope, InitializerTask{
		Name: identity,
		Role: BackgroundTask,
		Factory: func(context.Context) (func(context.Context) error, error) {
			return binding.observe, nil
		},
	}); err != nil {
		return err
	}
	return RegisterInitializerResource(scope, spec.name, binding)
}

// observeStopping 业务作用：应用撤销准入时立即取消全部原任期，使命令退出无需等待资源先排干。
// 参数说明: 无。
// 返回：无。在实际发出止流请求后发布本观察栈退出。
func (g *redisLeaderGroup) observeStopping() {
	defer close(g.stopDone)
	<-g.app.Stopping()
	g.stopElections()
}

// stopElections 业务作用：并列撤销所有原租约的本地接纳，不为某个慢 Redis 来源延迟其它来源。
// 参数说明: 无。
// 返回：无。实际解锁由各自原竞选任务继续完成。
func (g *redisLeaderGroup) stopElections() {
	for _, binding := range g.elections {
		// 先同步取消任期，再等待业务释放在途借用，避免业务继续等待旧领导权。
		binding.election.BeginShutdown()
	}
}

// close 业务作用：等待本组止流通知和所有原竞选实际退出，再允许依赖释放原连接。
// 参数说明：
// - ctx：应用同一停机预算。
// 返回：真实完成后允许收尾；仍运行时保留原依赖，异常任务的已完成事实进入应用历史。
func (g *redisLeaderGroup) close(ctx context.Context) error {
	g.stopElections()
	for _, binding := range g.elections {
		err := binding.election.Wait(ctx)
		if errors.Is(err, nadis.ErrLeaderExited) {
			// 原任务异常与实际退出分别裁决，只有已退出任务的固定错误可作为历史继续收尾。
			if !errors.Is(g.app.Snapshot().Err, err) {
				g.app.observeFailureHistory(g.app.recordFailure(err))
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

// observe 业务作用：在应用开放后独立刷新原竞选的存活证据。
// 参数说明：
// - ctx：原后台任务的停止范围。
// 返回：正常停机时为 nil，登记观察异常时报告原错误。
func (b *redisLeaderBinding) observe(ctx context.Context) error {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for ctx.Err() == nil {
		if err := b.refreshReadiness(); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
	return nil
}

// refreshReadiness 业务作用：用竞选任务存活更新依赖证据，避免未赢得租约被误判为来源故障。
// 参数说明: 无。
// 返回：有限 Ready、Degraded 观察或原登记错误；健康信息不授予业务任期。
func (b *redisLeaderBinding) refreshReadiness() error {
	if b.election.IsRunning() {
		return b.health.Observe(DependencyReady, ReadinessHealthy)
	}
	return b.health.Observe(DependencyDegraded, ReadinessDegraded)
}

// RedisLeader 业务作用：按确切名称交付本 Service 原竞选的窄业务句柄。
// 参数说明：
// - name：已启用竞选的原名称。
// 返回：绑定同一应用和原竞选的句柄。未开放、缺名或已关闭时拒绝。
func (a *Application) RedisLeader(name string) (*ManagedRedisLeader, error) {
	if !validNamedStoreName(name) {
		return nil, ErrResourceInvalid
	}
	handle, err := lookupReadyInitializerHandle[*redisLeaderBinding](a, RedisLeadersInitializer, name)
	if err != nil {
		return nil, err
	}
	return &ManagedRedisLeader{
		gate:   a.gate,
		handle: handle,
	}, nil
}

// LookupRedisLeader 业务作用：为声明依赖的 Service 初始化器冻结原竞选业务引用。
// 参数说明：
// - scope：当前具有 RedisLeadersInitializer 依赖的阶段范围。
// - name：原启用竞选的精确名称。
// 返回：应用开放后可使用的原句柄，缺名、错代或未授权时拒绝。
func LookupRedisLeader(scope *Scope, name string) (*ManagedRedisLeader, error) {
	if !validNamedStoreName(name) {
		return nil, ErrResourceInvalid
	}
	handle, err := LookupInitializerResource[*redisLeaderBinding](scope, RedisLeadersInitializer, name)
	if err != nil {
		return nil, err
	}
	return &ManagedRedisLeader{
		gate:   scope.gate,
		handle: handle,
	}, nil
}

// IsLeader 业务作用：读取当前应用与原 Redis 本地任期是否仍同时有效。
// 参数说明: 无。
// 返回：同一应用已开放且当前持有资格时为真，不能代替外部 fencing。
func (l *ManagedRedisLeader) IsLeader() bool {
	return l != nil && l.gate != nil && l.handle.value != nil && l.gate.Ready() &&
		l.handle.value.election.IsLeader()
}

// Run 业务作用：将本次真实工作绑定到应用、原 Redis 来源和当前租约任期。
// 参数说明：
// - ctx：原业务预算。
// - work：接收原任期取消信号的同步幂等正文，应以外部 fencing 验证排他写。
// 返回：任内完成时交付 true 和原结果；无任期或失权时为 false，关闭拒绝，实际任务退出才归还来源。
func (l *ManagedRedisLeader) Run(ctx context.Context, work func(context.Context) error) (bool, error) {
	if l == nil || l.gate == nil || work == nil {
		return false, ErrRedisLeadersPlan
	}
	// 启动准备阶段的竞选可以取得租约，应用开放前仍不准执行任期业务。
	if err := l.gate.Admit(func() error {
		return nil
	}); err != nil {
		if errors.Is(err, ErrNotReady) {
			return false, nil
		}
		return false, err
	}
	var completed bool
	err := l.handle.Use(ctx, func(binding *redisLeaderBinding) error {
		return binding.sources.Use(ctx, func(sources RedisSources) error {
			// 原来源真实借用涵盖完整任期正文，取消只撤销资格，不能提前释放业务仍可能使用的连接。
			return sources.Use(ctx, binding.source, func(redis.Cmdable) error {
				var err error
				completed, err = binding.election.RunTerm(ctx, work)
				return err
			})
		})
	})
	return completed, err
}
