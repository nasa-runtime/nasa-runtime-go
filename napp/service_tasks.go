package napp

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
)

const MaxManagedTasks = 256
const serviceTaskComponent = "napp.service.tasks"

var (
	ErrTaskPlan         = errors.New("napp: invalid managed task plan")
	ErrCriticalTaskExit = errors.New("napp: critical task exited while running")
	ErrManagedTaskPanic = errors.New("napp: managed task panicked")
	ErrManagedTaskExit  = errors.New("napp: managed task exited abnormally")
	ErrTaskFactoryPanic = errors.New("napp: managed task factory panicked")
	ErrTaskObservation  = errors.New("napp: managed task observation failed")
)

// TaskRole 决定运行期退出是否撤销应用资格，零值不是隐式默认角色。
type TaskRole uint8

const (
	CriticalTask TaskRole = iota + 1
	BackgroundTask
)

// ManagedTask 是在启动前冻结的一次受管正文，可由静态输入或UserHook登记，不包含运行期注册、重试或替代执行策略。
type ManagedTask struct {
	Name string
	Role TaskRole
	// Run 在全部组件准备和启动屏障通过后执行，必须等待自身派生的子操作。
	Run func(context.Context) error
}

// TaskOutcome 只描述受管正文的实际结局，关键性与观测异常由独立字段表达。
type TaskOutcome string

const (
	TaskPending   TaskOutcome = "pending"
	TaskRunning   TaskOutcome = "running"
	TaskCompleted TaskOutcome = "completed"
	TaskFailed    TaskOutcome = "failed"
	TaskPanicked  TaskOutcome = "panicked"
	TaskExited    TaskOutcome = "exited"
	TaskCanceled  TaskOutcome = "canceled"
)

// ManagedTaskResult 是单个固定任务的独立观察，不保留panic正文。
type ManagedTaskResult struct {
	ID                uint64
	Name              string
	Role              TaskRole
	Outcome           TaskOutcome
	Started           bool
	Finished          bool
	CriticalFailure   bool
	ObservationFailed bool
	FactoryFailed     bool // 暂存工厂返回错误、nil正文或panic，正文尚未启动。
	Err               error
}

// TaskSupervisorState 的Closed只表示本任务集合实际完成，不能代替所属Application的资源关闭事实。
type TaskSupervisorState struct {
	OwnerID           uint64
	Started           bool
	Activating        bool
	Remaining         int
	Stopped           bool
	Closed            bool
	Failed            bool
	ObservationFailed bool
	Tasks             []ManagedTaskResult
}

// TaskSupervisor 为静态、UserHook和Hosted Service任务保留真实正文、报告和终态日志责任；使用后不可复制。
type TaskSupervisor struct {
	mu                *sync.Mutex
	id                uint64
	application       *Application
	tasks             []ManagedTask
	factories         []func(context.Context) (func(context.Context) error, error)
	results           []ManagedTaskResult
	ctx               context.Context
	cancel            context.CancelFunc
	released          chan struct{}
	done              chan struct{}
	started           bool
	activating        bool
	remaining         int
	stopped           bool
	failed            bool
	finalizing        bool
	closed            bool
	observationFailed bool

	startupGRPC             bool
	startupGRPCRegistration bool
}

// NewService 业务作用：冻结组件和静态任务计划，把受管正文的真实排干放在全部依赖释放之前。
// 参数说明：
// - components：最多1024个显式组件，总依赖边最多16384，名称沿资源身份的256字节规则。
// - tasks：最多256个唯一名称的固定任务，必须明确CriticalTask或BackgroundTask及非nil正文。
// 返回：尚未启动的Application与任务观察器；Start沿原应用屏障，关键任务运行期任意退出触发Fail，后台任务只记录结果。
func NewService(components []Component, tasks []ManagedTask) (application *Application, supervisor *TaskSupervisor, err error) {
	defer func() {
		observeTaskPlan(len(tasks), err)
	}()
	if len(components) > 1024 || len(tasks) > MaxManagedTasks {
		return nil, nil, ErrTaskPlan
	}
	dependencies := make([]string, len(components))
	edges := 0
	for index, component := range components {
		if !validResourceName(component.Name) || component.Name == serviceTaskComponent || len(component.Dependencies) > 16384-edges {
			return nil, nil, ErrTaskPlan
		}
		edges += len(component.Dependencies)
		dependencies[index] = component.Name
	}
	frozen := make([]ManagedTask, len(tasks))
	results := make([]ManagedTaskResult, len(tasks))
	seen := make(map[string]struct{}, len(tasks))
	for index, task := range tasks {
		if !validResourceName(task.Name) || (task.Role != CriticalTask && task.Role != BackgroundTask) || task.Run == nil {
			return nil, nil, ErrTaskPlan
		}
		if _, exists := seen[task.Name]; exists {
			return nil, nil, ErrTaskPlan
		}
		seen[task.Name] = struct{}{}
		task.Name = strings.Clone(task.Name)
		frozen[index] = task
		results[index] = ManagedTaskResult{
			ID:      uint64(index + 1),
			Name:    task.Name,
			Role:    task.Role,
			Outcome: TaskPending,
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	owned := &TaskSupervisor{
		mu:        new(sync.Mutex),
		id:        applicationSequence.Add(1),
		tasks:     frozen,
		factories: make([]func(context.Context) (func(context.Context) error, error), len(tasks)),
		results:   results,
		ctx:       ctx,
		cancel:    cancel,
		released:  make(chan struct{}),
		done:      make(chan struct{}),
	}
	delivered := false
	defer func() {
		if !delivered {
			cancel()
		}
	}()
	plan := append([]Component(nil), components...)
	plan = append(plan, Component{
		Name:          serviceTaskComponent,
		Dependencies:  dependencies,
		Start:         owned.startServiceTasks,
		StopAdmission: owned.stopServiceTasks,
		Drain:         owned.drainServiceTasks,
	})
	application, err = New(plan...)
	if err != nil {
		return nil, nil, err
	}
	owned.application = application
	delivered = true
	return application, owned, nil
}

// Snapshot 业务作用：读取固定任务的实际结局及仍持有的执行责任，不把取消请求视为正文退出。
// 参数说明: 无。
// 返回：任务列表和状态的独立副本，原错误仅供宿主观察，不自动输出到日志。
func (s *TaskSupervisor) Snapshot() TaskSupervisorState {
	if s == nil || s.done == nil {
		return TaskSupervisorState{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return TaskSupervisorState{
		OwnerID:           s.id,
		Started:           s.started,
		Activating:        s.activating,
		Remaining:         s.remaining,
		Stopped:           s.stopped,
		Closed:            s.closed,
		Failed:            s.failed,
		ObservationFailed: s.observationFailed,
		Tasks:             append([]ManagedTaskResult(nil), s.results...),
	}
}

// String 业务作用：避免格式化展开任务闭包及原始业务错误。
// 参数说明: 无。
// 返回：固定类型名称。
func (s TaskSupervisor) String() string {
	return "napp.TaskSupervisor"
}

// GoString 业务作用：保持详细格式化中的任务内容保护。
// 参数说明: 无。
// 返回：固定类型名称。
func (s TaskSupervisor) GoString() string {
	return s.String()
}

// LogValue 业务作用：阻止结构化日志递归展开任务正文和错误对象。
// 参数说明: 无。
// 返回：固定类型文本。
func (s TaskSupervisor) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
