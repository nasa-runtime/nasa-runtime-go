package napp

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisSourcesResource 是应用 Redis 组件登记的命名来源资源。
const RedisSourcesResource = "sources"

var (
	ErrRedisSource           = errors.New("napp: Redis source is not configured")
	ErrRedisSourceReadiness  = errors.New("napp: Redis source readiness failed")
	ErrRedisSourceMonitor    = errors.New("napp: Redis source monitor exited")
	errRedisProbeInterrupted = errors.New("napp: Redis startup probe did not return")
)

// RedisSourceBinding 声明原客户端的关闭权；独立业务执行使用组件借用接口。
type RedisSourceBinding struct {
	Client      redis.UniversalClient
	CloseClient bool
}

// RedisSourcesOptions 给应用提供固定名称、已经装配的实际客户端和健康观察范围。
type RedisSourcesOptions struct {
	Name          string                        // 组件名，省略时使用 redis。
	Sources       map[string]RedisSourceBinding // 以确切来源名索引，如 default。
	ProbeTimeout  time.Duration                 // 每来源的 PING 范围，省略时使用 2 秒。
	ProbeInterval time.Duration                 // 各来源观察之间的间隔，省略时使用 1 秒。
}

// RedisSources 只开放按原名称执行同步 Redis 命令的资源能力。
type RedisSources interface {
	// Use 业务作用：在应用共享门禁下按确切名称接管一段同步 Redis 工作。
	// 参数说明：
	// - ctx：本次借用和业务操作的取消范围，正文须继续传给 Redis 调用。
	// - name：原配置的确切来源；需要默认来源时显式使用 default。
	// - action：同步业务正文，只能在回调内使用命令视图及派生的管线。
	// 返回：业务正文的原结果。启动中、停止、缺名或取消时不执行正文。
	Use(ctx context.Context, name string, action func(redis.Cmdable) error) error
}

type redisCommandView struct {
	redis.Cmdable
}

type redisSourcesOwner struct {
	options      RedisSourcesOptions
	names        []string
	application  atomic.Pointer[Application]
	resource     atomic.Pointer[resourceOwner]
	contributors []ReadinessContributor
	calls        sync.WaitGroup
	done         chan struct{}
	closeMu      sync.Mutex
	closed       map[string]bool
}

// resolveSource 业务作用：从启动冻结的物理来源中解析确切来源和兼容的默认别名。
// 参数说明：
// - name：业务声明的 Redis 来源，default 只在没有显式同名来源时才尝试 primary。
// 返回：实际来源名、原客户端的固定绑定和是否存在。缺名时不改变已登记内容。
func (o *redisSourcesOwner) resolveSource(name string) (string, RedisSourceBinding, bool) {
	binding, found := o.options.Sources[name]
	if !found && name == "default" {
		name = "primary"
		binding, found = o.options.Sources[name]
	}
	return name, binding, found
}

// NewRedisSourcesComponent 业务作用：在同一应用组件中拥有命名 Redis 来源的初始探测、业务准入和实际退出。
// 参数说明：
// - options：冻结来源表、实际客户端及明确移交的物理关闭权。
// 返回：未启动组件。来源为空、身份或观察配置非法，或同一客户端有竞争关闭权时拒绝。
func NewRedisSourcesComponent(options RedisSourcesOptions) (Component, error) {
	if options.Name == "" {
		options.Name = "redis"
	}
	if options.ProbeTimeout == 0 {
		options.ProbeTimeout = 2 * time.Second
	}
	if options.ProbeInterval == 0 {
		options.ProbeInterval = time.Second
	}
	if !validResourceName(options.Name) || len(options.Sources) == 0 || len(options.Sources) > 64 || options.ProbeInterval < 0 || options.ProbeTimeout < 0 {
		return Component{}, ErrResourceInvalid
	}
	clients := make(map[redis.UniversalClient]bool, len(options.Sources))
	for name, binding := range options.Sources {
		if !validResourceName(name) || nilResourceValue(binding.Client) {
			return Component{}, ErrResourceInvalid
		}
		if reflect.ValueOf(binding.Client).Comparable() {
			if ownsClose, duplicate := clients[binding.Client]; duplicate && (ownsClose || binding.CloseClient) {
				// 同一物理客户端可被借用，但发布多个拥有者会使一个名称关闭仍在用的能力。
				return Component{}, ErrResourceInvalid
			}
			clients[binding.Client] = binding.CloseClient
		}
	}
	options.Sources = maps.Clone(options.Sources)
	owner := &redisSourcesOwner{
		options: options,
		names:   slices.Sorted(maps.Keys(options.Sources)),
		done:    make(chan struct{}),
		closed:  make(map[string]bool),
	}
	return Component{
		Name:    options.Name,
		Prepare: owner.prepare,
		Drain:   owner.drain,
		Close:   owner.close,
	}, nil
}

// NewRedisSourcesBatchResource 业务作用：为有限任务准备命名的原 Redis 来源，保留相同探测、借用和退役责任。
// 参数说明：
// - options：原客户端的名称、实际来源、探测预算及关闭权。
// 返回：可交给 Batch 的依赖。配置无效时拒绝，实际连接在 Batch 准备时才探测。
func NewRedisSourcesBatchResource(options RedisSourcesOptions) (BatchResource, error) {
	component, err := NewRedisSourcesComponent(options)
	if err != nil {
		return BatchResource{}, err
	}
	return BatchResource{
		Name:          component.Name,
		Dependencies:  component.Dependencies,
		Prepare:       component.Prepare,
		StopAdmission: component.StopAdmission,
		Drain:         component.Drain,
		Close:         component.Close,
	}, nil
}

// prepare 业务作用：接管已经移交的物理来源，完成实际探测后登记同代的健康与命令能力。
// 参数说明：
// - ctx：应用共同启动范围。
// - scope：该组件的原始准备作用域。
// 返回：所有来源完成初始验证后发布资源，否则原组件继续承担已经取得的退出责任。
func (o *redisSourcesOwner) prepare(ctx context.Context, scope *Scope) error {
	if ctx == nil || !validResourceScope(scope) {
		return ErrResourceInvalid
	}
	app := scope.directory.application
	if app == nil || app.gate != scope.gate || scope.owner.prepareScope != scope {
		return ErrResourceInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !o.application.CompareAndSwap(nil, app) {
		// 返回失败的另一代应用不取得这些物理来源的退役及关闭权。
		return ErrResourceRegistrationClosed
	}
	// 实际探测和资源发布都可能失败，先登记唯一原应用的收尾责任。
	o.resource.Store(scope.owner)
	go o.run(app)
	var probes sync.WaitGroup
	results := make([]error, len(o.names))
	for index, name := range o.names {
		results[index] = errRedisProbeInterrupted
		probes.Go(func() {
			defer func() {
				// SDK 钩子异常离开时保留初始拒绝，已取得的原客户端由应用统一回收。
				_ = recover()
			}()
			results[index] = o.probe(ctx, o.options.Sources[name].Client)
		})
	}
	probes.Wait()
	for _, err := range results {
		if err != nil {
			return fmt.Errorf("%w: %w", ErrRedisSourceReadiness, err)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	definitions := make([]ReadinessDependency, len(o.names))
	for index, name := range o.names {
		definitions[index] = ReadinessDependency{
			Name: scope.name + "." + name,
			Policy: ReadinessPolicy{
				FailureThreshold:  1,
				RecoveryThreshold: 1,
			},
		}
	}
	contributors, err := registerComponentReadiness(app, scope, definitions)
	if err != nil {
		return err
	}
	o.contributors = contributors
	for _, contributor := range contributors {
		if err := contributor.Observe(DependencyReady, ReadinessHealthy); err != nil {
			return err
		}
	}
	return Provide[RedisSources](scope, RedisSourcesResource, o)
}

// probe 业务作用：只用实际 PING 结果确认原来源可达性。
// 参数说明：
// - parent：所有调用者共用的启动或监督范围。
// - client：该来源冻结的原客户端。
// 返回：Redis 确认成功或原命令错误。范围结束只取消等待，组件仍等待实际方法返回。
func (o *redisSourcesOwner) probe(parent context.Context, client redis.UniversalClient) error {
	ctx, cancel := context.WithTimeout(parent, o.options.ProbeTimeout)
	defer cancel()
	return client.Ping(ctx).Err()
}

// run 业务作用：在共享应用开放后监督各真实来源，停机时观察所有监控与已接管命令结束。
// 参数说明：
// - app：唯一接管来源的原应用。
// 返回：无返回值。真实监控与业务回调结束后才关闭完成通知。
func (o *redisSourcesOwner) run(app *Application) {
	defer close(o.done)
	ctx, cancel := context.WithCancel(context.Background())
	var tasks sync.WaitGroup
	select {
	case <-app.gate.Activation():
		for index, name := range o.names {
			tasks.Go(func() {
				o.monitor(ctx, app, o.options.Sources[name].Client, o.contributors[index])
			})
		}
		<-app.Stopping()
	case <-app.Stopping():
	}
	// 原应用先撤销 Gate，随后禁止新监控探测；已接管的正文和原诊断仍阻止关闭物理连接。
	cancel()
	tasks.Wait()
	o.calls.Wait()
}

// monitor 业务作用：独立观察每个 Redis 来源，失败只降级该项，恢复后更新同一健康权威。
// 参数说明：
// - ctx：原应用拥有的来源观察范围。
// - app：监督意外退出时负责撤销资格的原应用。
// - client：此观察绑定的实际 Redis 客户端。
// - contributor：此来源在原应用中的唯一健康贡献者。
// 返回：无返回值。正当停机结束观测；其它提前退出由原应用进入保护。
func (o *redisSourcesOwner) monitor(ctx context.Context, app *Application, client redis.UniversalClient, contributor ReadinessContributor) {
	defer func() {
		_ = recover()
	}()
	defer func() {
		_ = recover()
		if app.gate.Ready() {
			// 观察任务意外丢失时不能持续使用历史成功，由应用撤销业务资格并回收来源。
			app.Fail(ErrRedisSourceMonitor)
		}
	}()
	defer func() {
		_ = contributor.Observe(DependencyNotReady, ReadinessUnavailable)
	}()
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		state, reason := DependencyReady, ReadinessHealthy
		if err := o.probe(ctx, client); err != nil {
			state, reason = DependencyDegraded, ReadinessDegraded
		}
		if ctx.Err() != nil || !app.gate.Ready() {
			// 同期停止后的任何探测结果均不能恢复原来源的成功状态。
			return
		}
		if err := contributor.Observe(state, reason); err != nil {
			return
		}
		timer.Reset(o.options.ProbeInterval)
	}
}

// drain 业务作用：等待原应用的真实 Redis 使用和监控结束，外层期限不能提前释放物理责任。
// 参数说明：
// - ctx：本次应用关闭观察的共同范围。
// 返回：全部退出时为 nil，超时时保留未关闭的客户端及依赖。
func (o *redisSourcesOwner) drain(ctx context.Context) error {
	app := o.application.Load()
	if app == nil {
		return nil
	}
	select {
	case <-app.Stopping():
	default:
		return nil
	}
	select {
	case <-o.done:
		return nil
	case <-ctx.Done():
		select {
		case <-o.done:
			return nil
		default:
			return ctx.Err()
		}
	}
}

// close 业务作用：在原应用退役资源并结束全部依赖后释放显式移交的 Redis 客户端。
// 参数说明: 无。
// 返回：物理关闭的原错误。完成的关闭不再执行，未确认退出的客户端仍由原组件负责。
func (o *redisSourcesOwner) close() error {
	resource := o.resource.Load()
	if resource == nil || !resource.drained.Load() {
		// 只有原应用退役的资源可以关闭，失败的跨应用尝试不能替它提前释放依赖。
		return nil
	}
	o.closeMu.Lock()
	defer o.closeMu.Unlock()
	var failure error
	for _, name := range o.names {
		binding := o.options.Sources[name]
		if !binding.CloseClient || o.closed[name] {
			continue
		}
		if err := binding.Client.Close(); err != nil && !errors.Is(err, redis.ErrClosed) {
			// 不能确认物理退出时保留该来源，同时归还其它独立客户端的责任。
			failure = errors.Join(failure, err)
			continue
		}
		o.closed[name] = true
	}
	return failure
}

// Use 业务作用：使用 Redis 命令视图执行受管工作，实际回调退出前不释放应用所需物理资源。
// 参数说明：
// - ctx：本次借用范围，正文须继续传递给 Redis 命令。
// - name：原配置的确切来源名。
// - action：同步业务回调。
// 返回：原业务错误，或启动中、停止、缺名、取消等明确拒绝结果。
func (o *redisSourcesOwner) Use(ctx context.Context, name string, action func(redis.Cmdable) error) error {
	if action == nil {
		return ErrResourceUseInvalid
	}
	return o.useClient(ctx, name, func(client redis.UniversalClient) error {
		return action(redisCommandView{Cmdable: client})
	})
}

// useClient 保持原应用门禁并向内部适配器借用同一实际 Redis 来源。
//
// 业务作用：使需要原 SDK 命令选项的内部组件也由同一应用负责实际退出，原客户端关闭权不移交。
// 参数说明:
//   - ctx：本次调用的原上下文及期限。
//   - name：原登记表中的确切来源名称。
//   - action：同步内部调用，不保存客户端用于后来操作。
//
// 返回：同一物理来源的实际结果，或在装配和生命周期门禁内拒绝。
func (o *redisSourcesOwner) useClient(ctx context.Context, name string, action func(redis.UniversalClient) error) error {
	if ctx == nil {
		return ErrResourceUseInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var client redis.UniversalClient
	err := o.application.Load().gate.Admit(func() error {
		binding, ok := o.options.Sources[name]
		if !ok {
			return ErrRedisSource
		}
		client = binding.Client
		// 实际使用在门禁内登记，关停先撤销新借用，已有回调才可以继续完成原工作。
		o.calls.Add(1)
		return nil
	})
	if err != nil {
		return err
	}
	defer o.calls.Done()
	return action(client)
}
