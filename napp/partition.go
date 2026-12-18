package napp

import (
	"context"
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"strings"
	"time"

	"nasa/napart"
)

const PartitionResource = "partition"

var ErrPartitionPlan = errors.New("napp: invalid partition plan")

type PartitionPlan struct {
	Name             string
	Partitions       int
	GlobalInflight   int
	QueuePerType     int
	MaxTypeStates    int
	EvidenceCapacity int
	ShutdownTimeout  time.Duration
	NonCritical      bool
	DisableForce     bool
}

type PartitionOptions struct {
	DefaultRunner string
	Runners       []PartitionPlan
	Dependencies  []string
}

type partitionPlan struct {
	names   []PartitionPlan
	primary string
}

type partitionOwner struct {
	plan     *partitionPlan
	started  []*napart.NamedRunner
	monitors []chan struct{}
}

// PartitionRuntime 仅公开本应用冻结代次的业务提交和观测能力。
type PartitionRuntime struct {
	primary string
	handles map[string]*napart.RunnerHandle
}

// Runner 业务作用：从当前应用的固定目录获取只提交句柄。
// 参数说明：
// - name：精确名称，空串选择默认执行域。
// 返回：本代句柄与是否存在，缺失名称不触发动态登记。
func (p *PartitionRuntime) Runner(name string) (*napart.RunnerHandle, bool) {
	if name == "" {
		name = p.primary
	}
	h, ok := p.handles[name]
	return h, ok
}

// NewPartitionComponent 业务作用：冻结命名执行域、默认路由和依赖，在应用准备前完成配置校验。
// 参数说明：
// - options：宿主提供的静态分区计划和业务依赖。
// 返回：可用于构建独立应用的组件声明，非法容量、重名或默认域缺失时拒绝。
func NewPartitionComponent(options PartitionOptions) (Component, error) {
	if len(options.Runners) == 0 || len(options.Runners) > MaxReadinessDependencies {
		return Component{}, ErrPartitionPlan
	}
	plan := &partitionPlan{
		names:   slices.Clone(options.Runners),
		primary: options.DefaultRunner,
	}
	if plan.primary == "" {
		plan.primary = napart.DefaultRunner
	}
	slices.SortFunc(plan.names, func(a, b PartitionPlan) int {
		return strings.Compare(a.Name, b.Name)
	})
	registry, _ := napart.NewRunnerRegistry(len(plan.names))
	for i := range plan.names {
		p := &plan.names[i]
		if p.Partitions < 1 || p.Partitions > 65536 || (i > 0 && p.Name == plan.names[i-1].Name) {
			return Component{}, ErrPartitionPlan
		}
		p.Partitions = 1 << bits.Len(uint(p.Partitions-1))
		if p.ShutdownTimeout == 0 {
			p.ShutdownTimeout = 2 * time.Second
		}
		if p.ShutdownTimeout < 0 || p.ShutdownTimeout > 365*24*time.Hour {
			return Component{}, ErrPartitionPlan
		}
		if _, err := p.register(registry, nil); err != nil {
			return Component{}, ErrPartitionPlan
		}
	}
	if _, ok := registry.Get(plan.primary); !ok {
		return Component{}, ErrPartitionPlan
	}
	return Component{
		Name:          PartitionResource,
		Dependencies:  slices.Clone(options.Dependencies),
		partitionPlan: plan,
	}, nil
}

// register 业务作用：按冻结计划登记类型队列并绑定同一应用的动态准入。
// 参数说明：
// - registry：本次校验或应用独占的名称表。
// - gate：准备时的应用准入，静态校验时为空。
// 返回：仅登记控制对象，任何配置冲突都阻止启动。
func (p PartitionPlan) register(registry *napart.RunnerRegistry, gate napart.Admission) (*napart.NamedRunner, error) {
	return registry.GetOrCreateTyped(p.Name, napart.RunnerConfig{
		Partitions: p.Partitions,
		Capacity:   p.GlobalInflight,
		Admission:  gate,
	}, napart.TypedLimits{
		QueuePerType:     p.QueuePerType,
		MaxTypeStates:    p.MaxTypeStates,
		EvidenceCapacity: p.EvidenceCapacity,
	})
}

// bind 业务作用：为每个应用创建独立的分区所有者，隔离同名资源。
// 参数说明：
// - component：构建时复制的组件声明。
// 返回：绑定当前所有者的生命周期回调。
func (p *partitionPlan) bind(component Component) Component {
	owner := &partitionOwner{plan: p}
	component.Prepare = owner.prepare
	component.StopAdmission = owner.stop
	component.Drain = owner.drain
	return component
}

// prepare 业务作用：集中启动本应用的执行域并登记就绪监督，最后发布完整业务目录。
// 参数说明：
// - ctx：应用启动期限。
// - scope：本组件的资源发布权限。
// 返回：全部执行域已启动且目录登记成功，失败则由应用逆序回收已启动前缀。
func (o *partitionOwner) prepare(ctx context.Context, scope *Scope) error {
	app := scope.directory.application
	registry, _ := napart.NewRunnerRegistry(len(o.plan.names))
	runtime := &PartitionRuntime{
		primary: o.plan.primary,
		handles: make(map[string]*napart.RunnerHandle),
	}
	var definitions []ReadinessDependency
	for i, p := range o.plan.names {
		definitions = append(definitions, ReadinessDependency{
			Name: fmt.Sprintf("partition.runner.%d", i),
			Policy: ReadinessPolicy{
				AffectsReady:      !p.NonCritical,
				FailureThreshold:  1,
				RecoveryThreshold: 1,
			},
		})
	}
	signals, err := registerComponentReadiness(app, scope, definitions)
	if err != nil {
		return err
	}
	for i, p := range o.plan.names {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := p.register(registry, app)
		if err != nil {
			return err
		}
		h, err := n.Start()
		if err != nil {
			return err
		}
		// 先登记回收责任，再允许下一步失败，确保部分准备也不会遗留 worker。
		o.started = append(o.started, n)
		runtime.handles[p.Name] = h
		if err := signals[i].Observe(DependencyReady, ReadinessHealthy); err != nil {
			return err
		}
		done := make(chan struct{})
		o.monitors = append(o.monitors, done)
		go func() {
			defer close(done)
			<-h.Stopping()
			// 停止信号永不复用，运行期丧失关键分区时整个应用必须撤销准入。
			select {
			case <-app.Stopping():
				return
			default:
			}
			if !p.NonCritical {
				app.Fail(napart.ErrWorkerExited)
			}
			_ = signals[i].Observe(DependencyNotReady, ReadinessUnavailable)
		}()
	}
	// 发布完整目录后，业务仍须等待应用完成统一接流。
	return Provide(scope, PartitionResource, runtime)
}

// stop 业务作用：在任何排干等待前按启动的逆序撤回全部执行域准入。
// 参数说明：无。
// 返回：所有已启动的代次都已开始停止，不提前释放依赖。
func (o *partitionOwner) stop() {
	for i := len(o.started) - 1; i >= 0; i-- {
		o.started[i].RequestStop()
	}
}

// drain 业务作用：按计划预算等待工作与健康监督退出，期限不足时保留依赖。
// 参数说明：
// - ctx：应用共享的关闭期限。
// 返回：全部退出时成功，未收敛时返回等待原因供应用继续回收。
func (o *partitionOwner) drain(ctx context.Context) error {
	var pending error
	for i := len(o.started) - 1; i >= 0; i-- {
		p := o.plan.names[i]
		wait, cancel := context.WithTimeout(ctx, p.ShutdownTimeout)
		report := o.started[i].Stop(wait)
		cancel()
		if !report.Converged && !p.DisableForce {
			// 只有计划允许有损收口时才取消正文，发出取消并不能证明业务已退出。
			force, end := context.WithTimeout(ctx, p.ShutdownTimeout)
			report = o.started[i].ForceStop(force)
			end()
		}
		if !report.Converged {
			pending = errors.Join(pending, report.Err)
		}
	}
	for _, done := range o.monitors {
		select {
		case <-done:
		case <-ctx.Done():
			return errors.Join(pending, ctx.Err())
		}
	}
	return pending
}
