package napp

import (
	"context"
	"errors"
	"slices"
	"time"

	"nasa/nadis"
)

// RedisPipelinesInitializer 是应用命名 Redis 微批的固定初始化器身份。
const RedisPipelinesInitializer = "redis-pipelines"

// ErrRedisPipelineExited 表示受管 Redis 微批的原后台任务异常退出。
var ErrRedisPipelineExited = errors.New("napp: Redis pipeline worker exited")

type redisPipelineGroup struct {
	app       *Application
	pipelines []*redisPipelineBinding
	stopDone  chan struct{}
}

type redisPipelineBinding struct {
	pipeline *nadis.AutoPipeline
	health   ReadinessContributor
	critical bool
	stopping <-chan struct{}
}

// ManagedRedisPipeline 允许在原应用代次接纳命令和读取状态。关闭和原 Redis 来源由宿主持有。
type ManagedRedisPipeline struct {
	gate   *Gate
	handle Handle[*redisPipelineBinding]
}

// Initializer 业务作用：在 Service 中装配微批及其运行期健康观察。
// 参数说明：无。
// 返回：默认借用 redis 组件的初始化器，原计划无效时报错。
func (p *RedisPipelinesPlan) Initializer() (Initializer, error) {
	return p.initializer("redis", true)
}

// InitializerWithRedisSource 业务作用：为 Service 固定负责原物理 Redis 客户端的应用组件。
// 参数说明：
// - owner：已声明 RedisSources 的确切组件名称。
// 返回：同源准备、就绪和退出责任，组件名称或计划无效时报错。
func (p *RedisPipelinesPlan) InitializerWithRedisSource(owner string) (Initializer, error) {
	return p.initializer(owner, true)
}

// BatchInitializer 业务作用：在有限 Batch 内提供同一微批能力，任务结束时确保已入队命令排干。
// 参数说明：无。
// 返回：借用 redis 组件的单次初始化器，无 Service 就绪任务。
func (p *RedisPipelinesPlan) BatchInitializer() (Initializer, error) {
	return p.initializer("redis", false)
}

// BatchInitializerWithRedisSource 业务作用：为有限 Batch 显式绑定原 Redis 来源组件。
// 参数说明：
// - owner：已声明 RedisSources 的确切组件名称。
// 返回：同源的单次初始化和排干责任，组件名称或计划无效时报错。
func (p *RedisPipelinesPlan) BatchInitializerWithRedisSource(owner string) (Initializer, error) {
	return p.initializer(owner, false)
}

// initializer 业务作用：固定准备、健康观察与原来源归属，每次运行独立拥有队列。
// 参数说明：
// - owner：应用中的真实 Redis 来源组件。
// - service：是否在 Service 阶段装配健康观察和关键放行保护。
// 返回：冻结的应用初始化器，停用计划保持空。
func (p *RedisPipelinesPlan) initializer(owner string, service bool) (Initializer, error) {
	if p == nil || p.specs == nil || !validNamedStoreSource(owner) {
		return Initializer{}, ErrRedisPipelinesPlan
	}
	specs := slices.Clone(p.specs)
	kind := OneShotInitializer
	if service && len(specs) != 0 {
		kind = HostedInitializer
	}
	return Initializer{
		Name: RedisPipelinesInitializer,
		Kind: kind,
		Initialize: func(ctx context.Context, scope *Scope) error {
			if len(specs) == 0 {
				return nil
			}
			return installRedisPipelines(ctx, scope, owner, specs, service)
		},
	}, nil
}

// installRedisPipelines 业务作用：在固定 Redis 来源上准备全部队列并登记应用唯一关闭权。
// 参数说明：
// - ctx：共同准备预算。
// - scope：当前应用阶段资源和原来源权限。
// - ownerName：实际提供 Redis 客户端的组件。
// - specs：已冻结的所有启用微批。
// - service：是否登记 Service 观察与关键门禁。
// 返回：全部命名队列已登记时成功，部分失败仍由原应用负责关闭。
func installRedisPipelines(ctx context.Context, scope *Scope, ownerName string, specs []redisPipelineSpec, service bool) error {
	sources, err := Lookup[RedisSources](scope, ownerName, RedisSourcesResource)
	if err != nil {
		return err
	}
	group := &redisPipelineGroup{
		app:       scope.directory.application,
		pipelines: make([]*redisPipelineBinding, 0, len(specs)),
	}
	// 后续名称、健康或依赖可能拒绝。所有实际 flusher 必须先纳入同一回滚责任。
	if err := RegisterInitializerCleanup(scope, "redis-pipeline-group", group.close); err != nil {
		return err
	}
	err = sources.Use(ctx, func(resource RedisSources) error {
		owner, ok := resource.(*redisSourcesOwner)
		if !ok || owner == nil || owner.application.Load() != group.app {
			return ErrRedisPipelinesPlan
		}
		for _, spec := range specs {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := group.install(scope, owner, spec, service); err != nil {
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

// install 业务作用：为一个名称装配固定物理 Redis 来源、容量和其真实任务责任。
// 参数说明：
// - scope：本代初始化登记范围。
// - owner：应用已接管的原 Redis 来源和关闭权。
// - spec：当前微批的确切名称、容量及关键性。
// - service：是否需要持续健康。
// 返回：原命名资源已登记时成功；来源缺失或登记失败阻止启动。
func (g *redisPipelineGroup) install(scope *Scope, owner *redisSourcesOwner, spec redisPipelineSpec, service bool) error {
	_, source, found := owner.resolveSource(spec.source)
	if !found {
		return ErrRedisSource
	}
	pipeline, err := nadis.StartAutoPipeline(source.Client, spec.config)
	if err != nil {
		return err
	}
	binding := &redisPipelineBinding{
		pipeline: pipeline,
		critical: spec.critical,
		stopping: g.app.Stopping(),
	}
	g.pipelines = append(g.pipelines, binding)
	if service {
		if err := binding.prepareHealth(scope, spec.name); err != nil {
			return err
		}
	}
	return RegisterInitializerResource(scope, spec.name, binding)
}

// prepareHealth 业务作用：把 flusher 的真实活动登记到 Service 健康与关键启动权威。
// 参数说明：
// - scope：允许登记受监督任务和最终启动保护的同代范围。
// - name：本项确切的微批名称。
// 返回：初始活动证据、后续监督以及必要启动保护登记成功时为 nil。
func (b *redisPipelineBinding) prepareHealth(scope *Scope, name string) error {
	identity := "redis-pipeline:" + name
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

// guardActivation 业务作用：使最终接流与原关键 flusher 的实际准入权威共用同一保护。
// 参数说明：
// - publish：其余权威或原应用的同步内存发布。
// 返回：同一运行责任存在时继续原发布，权威已撤销时拒绝接流。
func (b *redisPipelineBinding) guardActivation(publish func() error) error {
	entered := false
	err := b.pipeline.WithRunning(func() error {
		entered = true
		// 保护保持到实际接流提交，启动阶段登记的健康不能代替当前准入权威。
		b.health.refreshReadinessEvidence(DependencyReady, ReadinessHealthy)
		return publish()
	})
	if !entered {
		b.health.refreshReadinessEvidence(DependencyNotReady, ReadinessUnavailable)
	}
	return err
}

// observe 业务作用：持续裁决原任务能否接纳命令，关键退出时使应用撤销接流。
// 参数说明：
// - ctx：本应用运行监督的停止范围。
// 返回：工整停机为 nil；关键任务已经退出时报告真实故障。
func (b *redisPipelineBinding) observe(ctx context.Context) error {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for ctx.Err() == nil {
		select {
		case <-b.stopping:
			return nil
		default:
		}
		state := b.pipeline.Observation()
		if state.State == nadis.AutoPipelineRunning && state.Accepting {
			if err := b.health.Observe(DependencyReady, ReadinessHealthy); err != nil {
				return err
			}
		} else if b.critical {
			select {
			case <-b.stopping:
				return nil
			default:
			}
			// 原责任终止时立即失去接流资格，避免健康快照继续传播曾经的可用证据。
			_ = b.health.Observe(DependencyNotReady, ReadinessUnavailable)
			return ErrRedisPipelineExited
		} else {
			if err := b.health.Observe(DependencyDegraded, ReadinessDegraded); err != nil {
				return err
			}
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

// observeStopping 业务作用：应用撤销入口时立即关闭所有队列的新命令准入。
// 参数说明：无。
// 返回：所有原 flusher 已收到排干请求后发布监督任务退出。
func (g *redisPipelineGroup) observeStopping() {
	defer close(g.stopDone)
	<-g.app.Stopping()
	g.stopPipelines()
}

// stopPipelines 业务作用：并列收回各源的微批准入，避免一个慢命令延迟其它入口的止流。
// 参数说明：无。
// 返回：所有队列均不再接纳新命令，原任务仍承担已接纳命令。
func (g *redisPipelineGroup) stopPipelines() {
	for _, binding := range g.pipelines {
		// 先关闭准入再等待业务借用归还，阻塞的队列提交会得到明确未执行回执。
		binding.pipeline.BeginShutdown()
	}
}

// close 业务作用：排干当前应用所有物理批次，保持固定 Redis 依赖直到后台真实退出。
// 参数说明：
// - ctx：应用原关闭预算。
// 返回：实际退出后允许依赖退役；预算耗尽会请求终止，确切未退出的来源仍归原应用。
func (g *redisPipelineGroup) close(ctx context.Context) error {
	g.stopPipelines()
	for _, binding := range g.pipelines {
		if err := binding.pipeline.Wait(ctx); err != nil {
			if binding.pipeline.Observation().State == nadis.AutoPipelineFailed {
				if !errors.Is(g.app.Snapshot().Err, ErrRedisPipelineExited) {
					g.app.observeFailureHistory(g.app.recordFailure(ErrRedisPipelineExited))
				}
				continue
			}
			// 停止预算只能发出取消请求，不能把尚未返回的原连接转交给关闭阶段。
			for _, pending := range g.pipelines {
				pending.pipeline.Abort()
			}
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

// RedisPipeline 业务作用：为本应用的已启用名称返回实际微批业务句柄。
// 参数说明：
// - name：启动期冻结的精确名称。
// 返回：同代句柄，未开放、缺名或已撤权时拒绝。
func (a *Application) RedisPipeline(name string) (*ManagedRedisPipeline, error) {
	if !validNamedStoreName(name) {
		return nil, ErrResourceInvalid
	}
	handle, err := lookupReadyInitializerHandle[*redisPipelineBinding](a, RedisPipelinesInitializer, name)
	if err != nil {
		return nil, err
	}
	return &ManagedRedisPipeline{
		gate:   a.gate,
		handle: handle,
	}, nil
}

// LookupRedisPipeline 业务作用：让声明依赖的下游阶段冻结同应用原微批能力。
// 参数说明：
// - scope：拥有 RedisPipelinesInitializer 初始化依赖的有效阶段。
// - name：原微批确切名称。
// 返回：在应用开放后可用的固定引用。缺名、错代或阶段拒绝时返回原错误。
func LookupRedisPipeline(scope *Scope, name string) (*ManagedRedisPipeline, error) {
	if !validNamedStoreName(name) {
		return nil, ErrResourceInvalid
	}
	handle, err := LookupInitializerResource[*redisPipelineBinding](scope, RedisPipelinesInitializer, name)
	if err != nil {
		return nil, err
	}
	return &ManagedRedisPipeline{
		gate:   scope.gate,
		handle: handle,
	}, nil
}

// Execute 业务作用：在本应用开放期间交付一条 Redis 微批命令并等待确切回执。
// 参数说明：
// - ctx：等待接纳和回执的业务预算。
// - args：完整 Redis 命令及参数。
// 返回：单条结果，停止或接纳前取消时明确未执行，结果未知时禁止自动重放。
func (p *ManagedRedisPipeline) Execute(ctx context.Context, args ...any) (any, error) {
	var value any
	err := p.use(ctx, func(pipeline *nadis.AutoPipeline) error {
		var err error
		value, err = pipeline.Execute(ctx, args...)
		return err
	})
	return value, err
}

// Enqueue 业务作用：把允许放弃回执的单条命令交给本应用原队列。
// 参数说明：
// - ctx：等待接纳的业务预算。
// - args：完整 Redis 命令及参数。
// 返回：成功仅代表本地移交，原后台仍负责实际派发和退出。
func (p *ManagedRedisPipeline) Enqueue(ctx context.Context, args ...any) error {
	return p.use(ctx, func(pipeline *nadis.AutoPipeline) error {
		return pipeline.Enqueue(ctx, args...)
	})
}

// Barrier 业务作用：在同一应用队列中建立前序命令已经过后台处理的顺序点。
// 参数说明：
// - ctx：等待接纳和原 PING 的业务预算。
// 返回：仅报告屏障自身回执，前序单条写入结果须分别裁决。
func (p *ManagedRedisPipeline) Barrier(ctx context.Context) error {
	return p.use(ctx, func(pipeline *nadis.AutoPipeline) error {
		return pipeline.Barrier(ctx)
	})
}

// Observation 业务作用：读取本句柄原队列实际维护的状态、待处理字节和回执计数。
// 参数说明：无。
// 返回：原队列的本地快照，即使退出亦可读。空句柄不提供活动证据。
func (p *ManagedRedisPipeline) Observation() nadis.AutoPipelineObservation {
	if p == nil || p.handle.value == nil {
		return nadis.AutoPipelineObservation{State: nadis.AutoPipelineFailed}
	}
	return p.handle.value.pipeline.Observation()
}

// use 业务作用：在应用门禁和原代资源均有效时取得一次同步命令责任。
// 参数说明：
// - ctx：业务调用的准入和回执预算。
// - action：使用原微批完成的单次同步操作。
// 返回：正文的 Redis 回执；未进入正文时明确报告命令未执行。
func (p *ManagedRedisPipeline) use(ctx context.Context, action func(*nadis.AutoPipeline) error) error {
	if p == nil || p.gate == nil || !p.gate.Ready() {
		return &nadis.NedisError{
			Kind:    nadis.KindNotExecuted,
			Msg:     "受管微批尚未开放或已经关闭",
			Wrapped: ErrClosed,
		}
	}
	entered := false
	err := p.handle.Use(ctx, func(binding *redisPipelineBinding) error {
		if !p.gate.Ready() {
			return ErrClosed
		}
		entered = true
		return action(binding.pipeline)
	})
	if !entered {
		return &nadis.NedisError{
			Kind:    nadis.KindNotExecuted,
			Msg:     "当前应用未接纳微批命令",
			Wrapped: err,
		}
	}
	return err
}
