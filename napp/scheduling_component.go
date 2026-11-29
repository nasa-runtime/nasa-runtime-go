package napp

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"time"

	"nasa/nadis"
	"nasa/napart"
	"nasa/nasched"
)

const SchedulingResource = "scheduling"

var ErrSchedulingPlan = errors.New("napp: invalid scheduling plan")

// ScheduledTask 声明当前应用的固定调度、执行顺序域及正文。
type ScheduledTask struct {
	Name     string
	Key      string
	Schedule nasched.Schedule
	Run      func(context.Context) error
	Leader   bool
	Group    string
	Timeout  time.Duration
	Misfire  nasched.MisfirePolicy
}

// SchedulingOptions 声明本应用拥有的调度任务、有限执行资源及选主计划。
type SchedulingOptions struct {
	Name         string
	Dependencies []string
	Partitions   int
	Capacity     int
	Tasks        []ScheduledTask
	Plan         *SchedulingPlan
	RedisOwner   string
	Recorder     nasched.ExecutionRecorder
	FireLog      nasched.FireLog
}

// SchedulingRuntime 提供同代调度的只读观察，调度、Runner 及租约关闭由应用持有。
type SchedulingRuntime struct {
	current atomic.Pointer[schedulingExecution]
}

// SchedulingSnapshot 保留任务、共享 Runner 和本节点的实际领导资格。
type SchedulingSnapshot struct {
	Tasks    []nasched.TaskSnapshot
	Runner   napart.RunnerSnapshot
	NodeID   string
	IsLeader bool
}

type schedulingExecution struct {
	runner    *napart.Runner
	scheduler *nasched.Scheduler
	leader    *nadis.Leader
	nodeID    string
}

type applicationSchedulingOwner struct {
	options   SchedulingOptions
	app       *Application
	execution *schedulingExecution
	runtime   SchedulingRuntime
	locker    *nadis.Locker
}

// NewSchedulingComponent 业务作用：让应用持有调度、分区执行域与可选 Redis 任期，从共享开放到真实排干。
// 参数说明：
// - options：冻结的任务、执行域与选主计划；空名称使用 scheduling，选主来源组件空名使用 redis。
// 返回：未启动的应用组件。任务计划在启动时完整核对，任何任务都不能在共享准入开放前触发。
func NewSchedulingComponent(options SchedulingOptions) (Component, error) {
	if options.Name == "" {
		options.Name = SchedulingResource
	}
	if !validResourceName(options.Name) || len(options.Tasks) > 65536 {
		return Component{}, ErrSchedulingPlan
	}
	options.Tasks = slices.Clone(options.Tasks)
	options.Dependencies = slices.Clone(options.Dependencies)
	if options.Plan != nil {
		plan := *options.Plan
		if plan.period <= 0 {
			return Component{}, ErrSchedulingPlan
		}
		options.Plan = &plan
		if plan.leader {
			if options.RedisOwner == "" {
				options.RedisOwner = "redis"
			}
			if !validResourceName(options.RedisOwner) {
				return Component{}, ErrSchedulingPlan
			}
			// 生命周期依赖保证竞选实际退位后才释放原 Redis 来源。
			if !slices.Contains(options.Dependencies, options.RedisOwner) {
				options.Dependencies = append(options.Dependencies, options.RedisOwner)
			}
		}
	}
	owner := &applicationSchedulingOwner{options: options}
	return Component{
		Name:          options.Name,
		Dependencies:  options.Dependencies,
		Prepare:       owner.prepare,
		Start:         owner.start,
		StopAdmission: owner.stop,
		Drain:         owner.drain,
	}, nil
}

// prepare 业务作用：在同一应用内登记调度观察视图并确定选主实际使用的 Redis 来源。
// 参数说明：
// - ctx：应用统一准备期限。
// - scope：此组件的资源登记权限。
// 返回：登记通过后可供依赖组件查找。缺少指定来源时拒绝，此阶段不启动竞选或执行正文。
func (o *applicationSchedulingOwner) prepare(ctx context.Context, scope *Scope) error {
	if ctx == nil || !validResourceScope(scope) || scope.directory.application == nil || o.app != nil {
		return ErrSchedulingPlan
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	o.app = scope.directory.application
	if plan := o.options.Plan; plan != nil && plan.leader {
		if err := o.prepareLeaderSource(ctx, scope, plan); err != nil {
			return err
		}
	}
	return Provide(scope, SchedulingResource, &o.runtime)
}

// prepareLeaderSource 业务作用：固定本应用已有的真实 Redis 来源供独立竞选，保持既有锁域和客户端所有权。
// 参数说明：
// - ctx：应用共同准备期限。
// - scope：已声明依赖的本组件资源范围。
// - plan：当前启动代的固定选主计划。
// 返回：原客户端的独立锁工厂已就绪。缺名、错类型或错代时拒绝，不新建连接。
func (o *applicationSchedulingOwner) prepareLeaderSource(ctx context.Context, scope *Scope, plan *SchedulingPlan) error {
	handle, err := Lookup[RedisSources](scope, o.options.RedisOwner, RedisSourcesResource)
	if err != nil {
		return errors.Join(ErrSchedulingPlan, err)
	}
	return handle.Use(ctx, func(resource RedisSources) error {
		owner, ok := resource.(*redisSourcesOwner)
		if !ok || owner == nil || owner.application.Load() != o.app {
			return ErrSchedulingPlan
		}
		_, source, found := owner.resolveSource(plan.redisSource)
		if !found {
			return errors.Join(ErrSchedulingPlan, ErrRedisSource)
		}
		o.locker = nadis.NewLocker(source.Client, redisLeaderLockPrefix)
		return nil
	})
}

// start 业务作用：在本应用启动代接管实际选主与任务执行，等待共享准入开放。
// 参数说明：
// - ctx：应用原启动期限。
// 返回：计划已安装并可等待接流；部分失败时保留已经创建的执行域给应用收尾。
func (o *applicationSchedulingOwner) start(ctx context.Context) error {
	if ctx == nil || o.app == nil || o.execution != nil {
		return ErrSchedulingPlan
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	execution := &schedulingExecution{}
	// 在任何后台副作用前登记实际责任，使部分启动也能有序退出调度和选主。
	o.execution = execution
	options := nasched.SchedulerOptions{
		Recorder: o.options.Recorder,
		FireLog:  o.options.FireLog,
	}
	if plan := o.options.Plan; plan != nil {
		execution.nodeID = plan.nodeID
		options.NodeID = plan.nodeID
		if plan.leader {
			// 复用已复验的原来源创建独立租约，未赢得选举并不阻断本应用启动。
			execution.leader = nadis.Elect(o.locker, plan.key, plan.period)
			options.DefaultLeader = execution.leader.IsLeader
		}
	}
	if len(o.options.Tasks) == 0 {
		o.runtime.current.Store(execution)
		return nil
	}
	runner, err := napart.NewRunner(napart.RunnerConfig{
		Partitions: o.options.Partitions,
		Capacity:   o.options.Capacity,
		Admission:  o.app,
	})
	if err != nil {
		return errors.Join(ErrSchedulingPlan, err)
	}
	// 先接管 Runner 责任，完整登记之前不开放任何触发。
	execution.runner = runner
	if telemetry, err := lookupRegisteredInitializerHandle[*Telemetry](o.app.directory, TelemetryInitializer, telemetryRuntimeResource); err == nil {
		options.SpanRecorder = (*telemetry.value).Recorder()
	}
	scheduler, err := nasched.NewSchedulerWithOptions(runner, len(o.options.Tasks), options)
	if err != nil {
		return errors.Join(ErrSchedulingPlan, err)
	}
	execution.scheduler = scheduler
	for _, task := range o.options.Tasks {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := scheduler.RegisterWithOptions(task.Name, task.Key, task.Schedule, task.Run, nasched.TaskOptions{
			Leader:  task.Leader,
			Group:   task.Group,
			Timeout: task.Timeout,
			Misfire: task.Misfire,
		}); err != nil {
			return errors.Join(ErrSchedulingPlan, err)
		}
	}
	// 控制循环只等待共享开闸；执行受理还会复验当前应用就绪与停机。
	if err := scheduler.Start(o.app.gate.Activation()); err != nil {
		return errors.Join(ErrSchedulingPlan, err)
	}
	o.runtime.current.Store(execution)
	return nil
}

// stop 业务作用：撤销调度触发和执行域的新受理，保留在途正文和结果观察的所有权。
// 参数说明: 无。
// 返回：无返回值，未完整启动的部分资源也会被停止。
func (o *applicationSchedulingOwner) stop() {
	if o.execution == nil {
		return
	}
	// 先停止触发并通知真实正文，再关闭底层队列的新受理。
	if o.execution.scheduler != nil {
		o.execution.scheduler.StopAdmission()
	}
	if o.execution.runner != nil {
		o.execution.runner.StopAdmission()
	}
}

// drain 业务作用：等实际回调、收尾观察和分区 worker 全部归还责任，再让本地竞选退位。
// 参数说明：
// - ctx：应用统一的停机期限。
// 返回：全部真实退出才成功；观察失败时应用继续保留依赖和遥测出口。
func (o *applicationSchedulingOwner) drain(ctx context.Context) error {
	if o.execution == nil {
		return nil
	}
	if o.execution.scheduler != nil {
		if err := o.execution.scheduler.Wait(ctx); err != nil {
			return err
		}
	}
	if o.execution.runner != nil {
		if err := o.execution.runner.Wait(ctx); err != nil {
			return err
		}
	}
	if leader := o.execution.leader; leader != nil {
		// 正文真正退出后才交还原租约，避免新节点先取得该锁域而旧调度仍在执行。
		err := leader.Close(ctx)
		if errors.Is(err, nadis.ErrLeaderExited) {
			if !errors.Is(o.app.Snapshot().Err, err) {
				o.app.observeFailureHistory(o.app.recordFailure(err))
			}
			return nil
		}
		return err
	}
	return nil
}

// Snapshot 业务作用：读取同代调度的执行域和实际本地领导资格供宿主观察。
// 参数说明: 无。
// 返回：独立统计与本地资格观察，尚未发布实际调度时为空。
func (r *SchedulingRuntime) Snapshot() SchedulingSnapshot {
	if r == nil {
		return SchedulingSnapshot{}
	}
	execution := r.current.Load()
	if execution == nil {
		return SchedulingSnapshot{}
	}
	snapshot := SchedulingSnapshot{
		NodeID:   execution.nodeID,
		IsLeader: execution.leader.IsLeader(),
	}
	if execution.scheduler != nil {
		snapshot.Tasks = execution.scheduler.Snapshot()
		snapshot.Runner = execution.runner.Snapshot()
	}
	return snapshot
}
