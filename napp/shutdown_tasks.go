package napp

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"time"
)

const MaxGracefulShutdownTasks = 256
const shutdownTasksComponent = "napp.shutdown.tasks"

var (
	ErrShutdownTaskPlan        = errors.New("napp: invalid graceful shutdown task plan")
	ErrShutdownTaskPanic       = errors.New("napp: graceful shutdown task panicked")
	ErrShutdownTaskExit        = errors.New("napp: graceful shutdown task exited abnormally")
	ErrShutdownTaskObservation = errors.New("napp: graceful shutdown observation failed")
	ErrShutdownTaskAbandoned   = errors.New("napp: graceful shutdown task budget exhausted")
)

// GracefulShutdownTask是一次性业务收尾，不能关闭由组件拥有的底层资源，必须等待自身派生工作。
type GracefulShutdownTask struct {
	Name     string
	Priority int32
	Run      func(context.Context) error
}

type ShutdownTaskOutcome string

const (
	ShutdownTaskPending   ShutdownTaskOutcome = "pending"
	ShutdownTaskRunning   ShutdownTaskOutcome = "running"
	ShutdownTaskCompleted ShutdownTaskOutcome = "completed"
	ShutdownTaskFailed    ShutdownTaskOutcome = "failed"
	ShutdownTaskPanicked  ShutdownTaskOutcome = "panicked"
	ShutdownTaskExited    ShutdownTaskOutcome = "exited"
	ShutdownTaskTimedOut  ShutdownTaskOutcome = "timed_out"
	ShutdownTaskAbandoned ShutdownTaskOutcome = "abandoned"
	ShutdownTaskSkipped   ShutdownTaskOutcome = "skipped"
)

// GracefulShutdownResult把业务结局和真实执行、defer及日志完成分开，不以期限代替退出证明。
type GracefulShutdownResult struct {
	ID                uint64 // 本组内固定登记身份，优先级排序不改变已有身份。
	Name              string
	Priority          int32
	Outcome           ShutdownTaskOutcome
	Started           bool
	Finished          bool
	ObservationFailed bool
	Deadline          time.Time
	Err               error
}

// GracefulShutdownReport只观察业务停机组，Finished不能代替Application的ResourcesClosed。
type GracefulShutdownReport struct {
	OwnerID           uint64
	Entered           bool
	Started           bool
	Finished          bool
	ObservationFailed bool
	Deadline          time.Time
	Pending           int
	Tasks             []GracefulShutdownResult
}

type shutdownTaskGroup struct {
	mu                sync.Mutex
	id                uint64
	application       *Application
	tasks             []GracefulShutdownTask
	results           []GracefulShutdownResult
	done              chan struct{}
	entered           bool
	started           bool
	finished          bool
	observationFailed bool
	deadline          time.Time
}

// withShutdownTasks 业务作用：在既有资源之后插入唯一业务收尾owner，使动作完成之前底层依赖不能释放。
// 参数说明：
// - components：既有显式资源，非空收尾组占一个额外组件名额和直接依赖边。
// - tasks：最多256项，canonical名称唯一、正文非nil，优先级升序且同优先级保持输入顺序。
// 返回：独立扩展计划和未启动组；非法声明不调用正文，空集合不增加内部组件。
func withShutdownTasks(components []Component, tasks []GracefulShutdownTask) (plan []Component, group *shutdownTaskGroup, err error) {
	return withShutdownTaskRegistration(components, tasks, false)
}

// withShutdownTaskRegistration 业务作用：为静态动作或Service业务登记预留同一收尾组件，避免启动后扩展依赖图。
// 参数说明：
// - components：原显式资源图，复制后扩展。
// - tasks：构造时已知的固定动作。
// - reserve：允许UserHook随后登记时，即使空集合也预留组。
// 返回：固定组件图与唯一组，容量及依赖边沿原边界，未开启登记且为空时保持无组行为。
func withShutdownTaskRegistration(components []Component, tasks []GracefulShutdownTask, reserve bool) (plan []Component, group *shutdownTaskGroup, err error) {
	defer func() {
		observeShutdownTaskPlan(err)
	}()
	if len(tasks) == 0 && !reserve {
		return components, nil, nil
	}
	if len(tasks) > MaxGracefulShutdownTasks || len(components) > 1023 {
		return nil, nil, ErrShutdownTaskPlan
	}
	dependencies := make([]string, len(components))
	edges := len(components)
	for index, component := range components {
		if component.Name == shutdownTasksComponent || len(component.Dependencies) > 16384-edges {
			return nil, nil, ErrShutdownTaskPlan
		}
		edges += len(component.Dependencies)
		dependencies[index] = component.Name
	}
	frozen := make([]GracefulShutdownTask, len(tasks))
	seen := make(map[string]bool, len(tasks))
	for index, task := range tasks {
		if !validInitializerName(task.Name) || task.Run == nil || seen[task.Name] {
			return nil, nil, ErrShutdownTaskPlan
		}
		seen[task.Name] = true
		task.Name = strings.Clone(task.Name)
		frozen[index] = task
	}
	sort.SliceStable(frozen, func(i, j int) bool {
		return frozen[i].Priority < frozen[j].Priority
	})
	g := &shutdownTaskGroup{
		id:      applicationSequence.Add(1),
		tasks:   frozen,
		results: make([]GracefulShutdownResult, len(frozen)),
		done:    make(chan struct{}),
	}
	for index, task := range frozen {
		g.results[index] = GracefulShutdownResult{
			ID:       uint64(index + 1),
			Name:     task.Name,
			Priority: task.Priority,
			Outcome:  ShutdownTaskPending,
		}
	}
	plan = append([]Component(nil), components...)
	plan = append(plan, Component{
		Name:         shutdownTasksComponent,
		Dependencies: dependencies,
		Prepare:      g.prepare,
		Close:        g.close,
	})
	applicationLogger.Info("graceful shutdown plan prepared", "operation", "shutdown_tasks_plan", "shutdown_owner_id", g.id, "tasks", len(frozen))
	return plan, g, nil
}

// prepare 业务作用：全部声明依赖准备成功后才授予业务收尾执行资格，早期失败不能操作尚未准备的资源。
// 参数说明：
// - ctx：当前应用启动预算。
// - scope：所属组件作用域，不登记额外资源。
// 返回：仍有启动资格时标记Entered；取消时不授予动作资格。
func (g *shutdownTaskGroup) prepare(ctx context.Context, scope *Scope) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	g.mu.Lock()
	g.entered = true
	g.mu.Unlock()
	return nil
}

// ShutdownTasks 业务作用：观察本应用业务收尾任务的唯一结果，不触发停止、重试或新的执行。
// 参数说明: 无。
// 返回：任务和错误引用的独立快照；有效应用未配置任务时Finished为true，仅表示没有该组责任。
func (a *Application) ShutdownTasks() GracefulShutdownReport {
	if a == nil || a.gate == nil {
		return GracefulShutdownReport{}
	}
	g := a.shutdownTasks
	if g == nil {
		return GracefulShutdownReport{Finished: true}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	result := GracefulShutdownReport{
		OwnerID:           g.id,
		Entered:           g.entered,
		Started:           g.started,
		Finished:          g.finished,
		ObservationFailed: g.observationFailed,
		Deadline:          g.deadline,
		Tasks:             append([]GracefulShutdownResult(nil), g.results...),
	}
	for _, task := range g.results {
		if !task.Finished {
			result.Pending++
		}
	}
	return result
}

// ShutdownTasks 业务作用：向Service宿主交付业务停机任务的实际状态，保留运行器的唯一生命周期控制权。
// 参数说明: 无。
// 返回：原应用组快照，零值运行器返回空报告。
func (r *ServiceRunner) ShutdownTasks() GracefulShutdownReport {
	if r == nil || r.application == nil {
		return GracefulShutdownReport{}
	}
	return r.application.ShutdownTasks()
}

// ShutdownTasks 业务作用：向Batch宿主独立报告业务正文之后的停机任务，不改写正文首因或退出码。
// 参数说明: 无。
// 返回：原应用组快照，零值Batch返回空报告。
func (b *Batch) ShutdownTasks() GracefulShutdownReport {
	if b == nil || b.application == nil {
		return GracefulShutdownReport{}
	}
	return b.application.ShutdownTasks()
}
