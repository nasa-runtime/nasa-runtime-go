package napp

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"nasa/nadis"
)

// RedisSubscriptionsInitializer 是命名 Redis Pub/Sub 消费的原 Service 初始化器名称。
const RedisSubscriptionsInitializer = "redis-subscriptions"

type redisSubscriptionGroup struct {
	app      *Application
	bindings []*managedRedisSubscription
	stopDone chan struct{}
}

type managedRedisSubscription struct {
	app     *Application
	client  redis.UniversalClient
	options nadis.ConfirmedSubscriptionOptions
	handler RedisSubscriptionHandler
	health  ReadinessContributor

	mu      sync.Mutex
	current *nadis.ConfirmedSubscription
	stopped bool
}

// Initializer 业务作用：为每个已启用名称绑定唯一业务处理器，使用默认的 Redis 来源组件。
// 参数说明：
// - handlers：按启动计划准确名称索引的同步消息处理器。
// 返回：固定 Service 初始化器。缺少处理器、多余名称或非法计划拒绝。
func (p *RedisSubscriptionsPlan) Initializer(handlers map[string]RedisSubscriptionHandler) (Initializer, error) {
	return p.InitializerWithRedisSource("redis", handlers)
}

// InitializerWithRedisSource 业务作用：固定实际 Redis 组件和全部业务处理器，准备期禁止隐式改绑。
// 参数说明：
// - owner：实际拥有 RedisSources 的原组件。
// - handlers：与启用计划一一对应的同步回调。
// 返回：完整 Service 初始化器，未启用时保持单次空声明。任何未知或停用引用拒绝。
func (p *RedisSubscriptionsPlan) InitializerWithRedisSource(owner string, handlers map[string]RedisSubscriptionHandler) (Initializer, error) {
	if p == nil || p.specs == nil || !validNamedStoreSource(owner) || len(handlers) != len(p.specs) {
		return Initializer{}, ErrRedisSubscriptionsPlan
	}
	specs := slices.Clone(p.specs)
	selected := make([]RedisSubscriptionHandler, len(specs))
	for index, spec := range specs {
		handler := handlers[spec.name]
		if handler == nil {
			return Initializer{}, ErrRedisSubscriptionsPlan
		}
		selected[index] = handler
	}
	kind := OneShotInitializer
	if len(specs) != 0 {
		kind = HostedInitializer
	}
	return Initializer{
		Name: RedisSubscriptionsInitializer,
		Kind: kind,
		Initialize: func(ctx context.Context, scope *Scope) error {
			if len(specs) == 0 {
				return nil
			}
			return installRedisSubscriptions(ctx, scope, owner, specs, selected)
		},
	}, nil
}

// installRedisSubscriptions 业务作用：用已经准备的原 Redis 建立各命名订阅，全部确认后才允许 Service 接流。
// 参数说明：
// - ctx：建连及全部确认的共同启动期限。
// - scope：原初始化和 Redis 资源访问权限。
// - ownerName：确切的 RedisSources 组件。
// - specs：冻结的全部启用计划。
// - handlers：与计划保持同序的实际回调。
// 返回：实际连接、监督任务和就绪责任全部登记后成功；部分失败由原应用继续实际回收。
func installRedisSubscriptions(ctx context.Context, scope *Scope, ownerName string, specs []redisSubscriptionSpec,
	handlers []RedisSubscriptionHandler) error {
	sources, err := Lookup[RedisSources](scope, ownerName, RedisSourcesResource)
	if err != nil {
		return err
	}
	group := &redisSubscriptionGroup{
		app:      scope.directory.application,
		bindings: make([]*managedRedisSubscription, 0, len(specs)),
	}
	// 部分准备也可能已拥有独占 socket，先交出关闭责任，再发送 SUBSCRIBE。
	if err := RegisterInitializerCleanup(scope, "redis-subscription-sockets", group.close); err != nil {
		return err
	}
	err = sources.Use(ctx, func(resource RedisSources) error {
		owner, ok := resource.(*redisSourcesOwner)
		if !ok || owner == nil || owner.application.Load() != group.app {
			return ErrRedisSubscriptionsPlan
		}
		for index, spec := range specs {
			if err := group.install(ctx, scope, owner, spec, handlers[index]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := StageInitializerTask(scope, InitializerTask{
		Name: "redis-subscriptions.observe",
		Role: BackgroundTask,
		Factory: func(context.Context) (func(context.Context) error, error) {
			return group.observe, nil
		},
	}); err != nil {
		return err
	}
	group.stopDone = make(chan struct{})
	go group.observeStopping()
	return nil
}

// install 业务作用：实证原 Redis 已接受全部频道，再把消息正文交给已冻结处理器的监督栈。
// 参数说明：
// - ctx：本次启动的真实准备范围。
// - scope：当前 Hosted 阶段。
// - owner：已准备、关闭前保有原来源的 Redis 组件。
// - spec：本订阅的确切名称、源和负载预算。
// - handler：该订阅的唯一业务正文。
// 返回：原真实会话、健康证据和任务已登记时成功；缺源、确认或登记失败拒绝启动。
func (g *redisSubscriptionGroup) install(ctx context.Context, scope *Scope, owner *redisSourcesOwner,
	spec redisSubscriptionSpec, handler RedisSubscriptionHandler) error {
	_, source, found := owner.resolveSource(spec.source)
	if !found {
		return ErrRedisSource
	}
	identity := "redis-subscription:" + spec.name
	health, err := registerInitializerReadiness(scope, identity, validResourceName(identity), ReadinessPolicy{
		AffectsReady:      spec.critical,
		FailureThreshold:  1,
		RecoveryThreshold: 1,
		StaleAfter:        15 * time.Second,
	})
	if err != nil {
		return err
	}
	session, err := nadis.OpenConfirmedSubscription(ctx, source.Client, spec.options)
	if err != nil {
		return err
	}
	binding := &managedRedisSubscription{
		app:     g.app,
		client:  source.Client,
		options: spec.options,
		handler: handler,
		health:  health,
		current: session,
	}
	g.bindings = append(g.bindings, binding)
	// 初始证据来自已完成的每一条 ACK，准备失败不会由后台试探代替。
	if err := health.Observe(DependencyReady, ReadinessHealthy); err != nil {
		return err
	}
	role := BackgroundTask
	if spec.critical {
		role = CriticalTask
		if err := stageStartupGuard(scope, binding.guardActivation); err != nil {
			return err
		}
	}
	return StageInitializerTask(scope, InitializerTask{
		Name: identity,
		Role: role,
		Factory: func(context.Context) (func(context.Context) error, error) {
			return binding.consume, nil
		},
	})
}

// observe 业务作用：即使没有新消息也维持当前实际会话的本地就绪证据。
// 参数说明：
// - ctx：原应用监督任务的停止范围。
// 返回：原应用停止时结束。只读取已经确认的原代状态，不做网络探活。
func (g *redisSubscriptionGroup) observe(ctx context.Context) error {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		for _, binding := range g.bindings {
			binding.refreshReadiness()
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}

// observeStopping 业务作用：应用关闭准入时立刻撤销所有订阅 socket，不等待仍在处理的旧正文。
// 参数说明: 无。
// 返回：无。源客户端仍由原应用保留至全部业务和关闭实际完成。
func (g *redisSubscriptionGroup) observeStopping() {
	defer close(g.stopDone)
	<-g.app.Stopping()
	for _, binding := range g.bindings {
		binding.stop()
	}
}

// close 业务作用：原处理器退出后等待全部物理会话和停止观察完成，继续保有 Redis 依赖。
// 参数说明：
// - ctx：原应用剩余关闭预算。
// 返回：实际全部退出时成功，取消或物理关闭失败保留来源责任。
func (g *redisSubscriptionGroup) close(ctx context.Context) error {
	for _, binding := range g.bindings {
		binding.stop()
	}
	for _, binding := range g.bindings {
		if session := binding.session(); session != nil {
			if err := session.Close(ctx); err != nil {
				return err
			}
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

// session 业务作用：读出原任务持有的确切物理会话，不改变停机权和连接归属。
// 参数说明: 无。
// 返回：当前原会话。重连准备期间可能没有已经确认的会话。
func (b *managedRedisSubscription) session() *nadis.ConfirmedSubscription {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.current
}

// stop 业务作用：永久撤销该订阅当前连接及安装新代的权限。
// 参数说明: 无。
// 返回：无。已受理回调须自己真实返回，停止只撤销后续消息及重连权。
func (b *managedRedisSubscription) stop() {
	b.mu.Lock()
	if b.stopped {
		b.mu.Unlock()
		return
	}
	// 先固定永久拒绝，之后任何迟到的完整确认不得重新成为当前会话。
	b.stopped = true
	session := b.current
	b.updateReadinessLocked()
	b.mu.Unlock()
	if session != nil {
		session.StopAdmission()
	}
}

// refreshReadiness 业务作用：在当前代与失败撤销共用的锁中发布本地证据，防止旧结果覆盖新连接状态。
// 参数说明: 无。
// 返回：无。证据只代表最后实际确认、未观察到失败的连接。
func (b *managedRedisSubscription) refreshReadiness() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.updateReadinessLocked()
}

// updateReadinessLocked 业务作用：根据受保护的当前代状态发布一条准确依赖观察。
// 参数说明: 无。
// 返回：无。调用方须已持有当前代状态锁；更新不执行外部 I/O。
func (b *managedRedisSubscription) updateReadinessLocked() {
	if !b.stopped && b.current != nil && b.current.IsOpen() {
		b.health.refreshReadinessEvidence(DependencyReady, ReadinessHealthy)
	} else {
		b.health.refreshReadinessEvidence(DependencyDegraded, ReadinessDegraded)
	}
}

// guardActivation 业务作用：在最终交付时复验关键订阅仍由原已确认会话提供本地证据。
// 参数说明：
// - publish：其余启动权威保护或原应用内存提交。
// 返回：原发布结果。已观察到失效或关闭时保留摘流并拒绝启动。
func (b *managedRedisSubscription) guardActivation(publish func() error) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.updateReadinessLocked()
	if b.stopped || b.current == nil || !b.current.IsOpen() {
		// 已失效的原连接不能让应用在启动末尾发布业务资格。
		return nadis.ErrSubscriptionUnavailable
	}
	return publish()
}

// consume 业务作用：在原 Service 单任务中顺序接收和处理有界消息，断线后用完整新确认恢复。
// 参数说明：
// - ctx：原应用监督和处理器取消范围。
// 返回：正常停机为 nil；超限或处理器失败属于终态，关键任务随后关闭应用准入。
func (b *managedRedisSubscription) consume(ctx context.Context) error {
	defer b.stop()
	session := b.session()
	for ctx.Err() == nil {
		message, err := session.Next(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, nadis.ErrSubscriptionPayload) {
			return err
		}
		if err != nil {
			session, err = b.reconnect(ctx, session)
			if ctx.Err() != nil {
				return nil
			}
			if session == nil {
				return err
			}
			continue
		}
		// 消息和回调分开裁决，停止后从旧 socket 取到的迟到消息不能再开始业务。
		if err := b.app.gate.Admit(func() error {
			return nil
		}); err != nil {
			return nil
		}
		if err := b.handler(ctx, message); err != nil && ctx.Err() == nil {
			return ErrRedisSubscriptionHandle
		}
	}
	return nil
}

// reconnect 业务作用：先以真实退出清除旧连接，再在固定来源上退避重建并核对完整新代。
// 参数说明：
// - ctx：原服务任务范围，每个候选仍受订阅建连期限。
// - previous：已经失效的原物理连接。
// 返回：重新确认的实际新代；停止或无法证明旧连接关闭时不开放新会话。
func (b *managedRedisSubscription) reconnect(ctx context.Context, previous *nadis.ConfirmedSubscription) (*nadis.ConfirmedSubscription, error) {
	b.refreshReadiness()
	if err := previous.Close(ctx); err != nil {
		return nil, err
	}
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return nil, nil
		case <-time.After(time.Second):
		}
		next, err := nadis.OpenConfirmedSubscription(ctx, b.client, b.options)
		if err != nil {
			continue
		}
		b.mu.Lock()
		if b.stopped || ctx.Err() != nil {
			b.stopped, b.current = true, next
			b.mu.Unlock()
			// 停止优先后，迟到真实确认只保留明确关闭责任，不能再次发布接流证据。
			return nil, next.Close(context.Background())
		}
		// 完整 ACK 已取得，切换物理指针和更新健康使用同一保护。
		b.current = next
		b.updateReadinessLocked()
		b.mu.Unlock()
		return next, nil
	}
	return nil, nil
}
