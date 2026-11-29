package napp

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"

	"nasa/napart"
	"nasa/nasched"
	"nasa/natelemetry"
)

const SchedulingResource = "scheduling"

var ErrSchedulingPlan = errors.New("napp: invalid local scheduling plan")

// ScheduledTask 声明当前应用的固定调度、执行顺序域及正文。
type ScheduledTask struct {
	Name     string
	Key      string
	Schedule nasched.Schedule
	Run      func(context.Context) error
}

// SchedulingOptions 声明本应用拥有的本地调度任务与有限执行资源。
type SchedulingOptions struct {
	Name         string
	Dependencies []string
	Partitions   int
	Capacity     int
	Tasks        []ScheduledTask
}

// SchedulingRuntime 提供同代本地调度的只读观察，调度及 Runner 的关闭由应用持有。
type SchedulingRuntime struct {
	current atomic.Pointer[schedulingExecution]
}

// SchedulingSnapshot 保留当前调度任务与其共享 Runner 的实际责任。
type SchedulingSnapshot struct {
	Tasks  []nasched.TaskSnapshot
	Runner napart.RunnerSnapshot
}

type schedulingExecution struct {
	runner    *napart.Runner
	scheduler *nasched.Scheduler
}

type applicationSchedulingOwner struct {
	options   SchedulingOptions
	app       *Application
	execution *schedulingExecution
	runtime   SchedulingRuntime
}

// NewSchedulingComponent 业务作用：让应用持有本地调度与分区执行域，从共享开放到真实排干。
// 参数说明：
// - options：冻结的任务声明、应用依赖与 Runner 容量；空名称使用 scheduling。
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

// prepare 业务作用：将原应用与本地调度的只读资源绑定，冻结业务借用身份。
// 参数说明：
// - ctx：应用统一准备期限。
// - scope：此组件的资源登记权限。
// 返回：登记通过后可供依赖组件查找。此阶段尚无执行凭据。
func (o *applicationSchedulingOwner) prepare(ctx context.Context, scope *Scope) error {
	if ctx == nil || !validResourceScope(scope) || scope.directory.application == nil || o.app != nil {
		return ErrSchedulingPlan
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	o.app = scope.directory.application
	return Provide(scope, SchedulingResource, &o.runtime)
}

// start 业务作用：按同代应用资格启动已完整验证的本地调度，等待共享准入开放。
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
	if len(o.options.Tasks) == 0 {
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
	// 先登记 Runner 的实际责任，调度注册或后继组件失败时仍可关闭本代 worker。
	execution := &schedulingExecution{runner: runner}
	o.execution = execution
	var recorder natelemetry.SpanRecorder
	if telemetry, err := lookupRegisteredInitializerHandle[*Telemetry](o.app.directory, TelemetryInitializer, telemetryRuntimeResource); err == nil {
		recorder = (*telemetry.value).Recorder()
	}
	scheduler, err := nasched.NewSchedulerWithRecorder(runner, len(o.options.Tasks), recorder)
	if err != nil {
		return errors.Join(ErrSchedulingPlan, err)
	}
	execution.scheduler = scheduler
	for _, task := range o.options.Tasks {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := scheduler.Register(task.Name, task.Key, task.Schedule, task.Run); err != nil {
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
	o.execution.runner.StopAdmission()
}

// drain 业务作用：等实际回调、收尾观察和分区 worker 全部归还本代责任。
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
	return o.execution.runner.Wait(ctx)
}

// Snapshot 业务作用：读取已安装本地调度的任务和 Runner 事实供宿主观察。
// 参数说明: 无。
// 返回：独立任务统计及 Runner 容量，尚未发布实际调度时为空。
func (r *SchedulingRuntime) Snapshot() SchedulingSnapshot {
	if r == nil {
		return SchedulingSnapshot{}
	}
	execution := r.current.Load()
	if execution == nil {
		return SchedulingSnapshot{}
	}
	return SchedulingSnapshot{
		Tasks:  execution.scheduler.Snapshot(),
		Runner: execution.runner.Snapshot(),
	}
}
