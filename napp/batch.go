package napp

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

const batchWorkComponent = "napp.batch.work"

var (
	ErrBatchPlan        = errors.New("napp: invalid batch plan")
	ErrBatchPanic       = errors.New("napp: batch panicked")
	ErrBatchExit        = errors.New("napp: batch exited abnormally")
	ErrBatchObservation = errors.New("napp: batch observation failed")
	ErrBatchPending     = errors.New("napp: batch resources remain pending")
)

// BatchResource 只准备有限工作负载的依赖，不注册Service常驻任务；回调沿Component的部分初始化与排干合同。
type BatchResource struct {
	Name          string
	Dependencies  []string
	Prepare       func(context.Context, *Scope) error
	StopAdmission func()
	Drain         func(context.Context) error
	Close         func() error
}

// BatchOptions 的零值使用30秒启动预算和首次停止起算的30秒共享停机预算，最大均为365天。
// 超时只请求协作取消或停止当前观察，不能截断真实回调、工作负载及其defer。
type BatchOptions struct {
	ShutdownTasks   []GracefulShutdownTask
	StartupTimeout  time.Duration
	ShutdownTimeout time.Duration
	// Notifications 为原配置代的通知计划；有限任务只可引用进程 default 渠道。
	Notifications *NotificationPlan
	// MetricsExporter 为有限工作负载装配同代抓取、推送及采集资源。
	MetricsExporter *MetricsExporterOptions
}

type BatchOutcome string

const (
	BatchPending       BatchOutcome = "pending"
	BatchRunning       BatchOutcome = "running"
	BatchCompleted     BatchOutcome = "completed"
	BatchFailed        BatchOutcome = "failed"
	BatchStartupFailed BatchOutcome = "startup_failed"
	BatchCanceled      BatchOutcome = "canceled"
	BatchPanicked      BatchOutcome = "panicked"
	BatchExited        BatchOutcome = "exited"
	BatchStopped       BatchOutcome = "stopped"
)

// BatchReport 分开保留业务首因与资源收尾事实，成功业务的ExitCode不会被后续关闭错误覆盖。
type BatchReport struct {
	Signal            ShutdownSignal
	OwnerID           uint64
	Outcome           BatchOutcome
	ExitCode          int
	WorkStarted       bool
	WorkFinished      bool
	RunFinished       bool
	Stopped           bool
	ObservationFailed bool
	ResourcesClosed   bool
	PrimaryErr        error
	LifecycleErr      error
	Pending           []string
	ShutdownDeadline  time.Time
}

// Batch 拥有一次同步有限工作负载及其资源；使用后不可复制，不公开Service就绪或常驻任务入口。
type Batch struct {
	mu                *sync.Mutex
	application       *Application
	workload          func(context.Context, *Scope) error
	options           BatchOptions
	notifications     *serviceNotifications
	scope             *Scope
	cancel            context.CancelFunc
	claimed           bool
	stopped           bool
	interrupted       ShutdownSignal
	controlFailed     bool
	workStarted       bool
	workFinished      bool
	runFinished       bool
	observationFailed bool
	outcome           BatchOutcome
	primary           error
	workDone          chan struct{}
	runDone           chan struct{}
}

// NewBatch 业务作用：在任何资源I/O之前冻结有限资源计划与唯一工作负载，保证准备先于业务、真实退出先于依赖关闭。
// 参数说明：
// - resources：最多1024个资源、16384条输入依赖边，名称沿256字节资源身份规则。
// - workload：非nil有限正文，须等待自身派生操作；收到冻结的直接依赖Scope，仅可Lookup而不可Provide。
// - options：独立启动及共享停机预算、可选同代通知与指标出口，零值采用默认预算。
// 返回：尚未运行的Batch；非法计划不执行回调，不自动创建信号监听或重试工作负载。
func NewBatch(resources []BatchResource, workload func(context.Context, *Scope) error, options BatchOptions) (batch *Batch, err error) {
	defer func() {
		observeBatchCall(0, err)
	}()
	if workload == nil || len(resources) > 1024 || options.StartupTimeout < 0 || options.ShutdownTimeout < 0 || options.StartupTimeout > 365*24*time.Hour || options.ShutdownTimeout > 365*24*time.Hour {
		return nil, ErrBatchPlan
	}
	if options.StartupTimeout == 0 {
		options.StartupTimeout = 30 * time.Second
	}
	if options.ShutdownTimeout == 0 {
		options.ShutdownTimeout = 30 * time.Second
	}
	b := &Batch{
		mu:       new(sync.Mutex),
		workload: workload,
		options:  options,
		outcome:  BatchPending,
		workDone: make(chan struct{}),
		runDone:  make(chan struct{}),
	}
	plan := make([]Component, 0, len(resources)+1)
	dependencies := make([]string, len(resources))
	edges := 0
	for index, resource := range resources {
		if !validResourceName(resource.Name) || resource.Name == batchWorkComponent || len(resource.Dependencies) > 16384-edges {
			return nil, ErrBatchPlan
		}
		edges += len(resource.Dependencies)
		dependencies[index] = resource.Name
		plan = append(plan, Component{
			Name:          resource.Name,
			Dependencies:  resource.Dependencies,
			Prepare:       resource.Prepare,
			StopAdmission: resource.StopAdmission,
			Drain:         resource.Drain,
			Close:         resource.Close,
		})
	}
	if options.MetricsExporter != nil {
		exporter, err := NewMetricsExporterComponent(*options.MetricsExporter)
		if err != nil {
			return nil, err
		}
		if len(plan) == 1024 || len(exporter.Dependencies) > 16384-edges || exporter.Name == batchWorkComponent {
			return nil, ErrBatchPlan
		}
		edges += len(exporter.Dependencies)
		// 原出口与正文使用同一准备链；待初始化和容量复验成功才放行采集及工作负载。
		plan = append(plan, exporter)
		dependencies = append(dependencies, exporter.Name)
		b.options.MetricsExporter = nil
	}
	if options.Notifications != nil {
		var err error
		plan, err = b.withNotifications(plan, options.Notifications, edges)
		if err != nil {
			return nil, err
		}
		dependencies = append(dependencies, serviceNotificationsComponent)
		b.options.Notifications = nil
	}
	plan, shutdownTasks, err := withShutdownTasks(plan, options.ShutdownTasks)
	if err != nil {
		return nil, err
	}
	b.options.ShutdownTasks = nil
	if shutdownTasks != nil {
		dependencies = append(dependencies, shutdownTasksComponent)
	}
	plan = append(plan, Component{
		Name:          batchWorkComponent,
		Dependencies:  dependencies,
		Prepare:       b.prepareBatchWork,
		StopAdmission: b.stopBatchWork,
		Drain:         b.drainBatchWork,
	})
	b.application, err = New(plan...)
	if err != nil {
		return nil, err
	}
	b.application.shutdownTasks = shutdownTasks
	if shutdownTasks != nil {
		shutdownTasks.application = b.application
	}
	if err := b.application.SetShutdownTimeout(options.ShutdownTimeout); err != nil {
		return nil, err
	}
	// Batch原Run栈负责业务与控制异常的首次结局，内层Start只解除真实准备屏障，不抢先发布其它首因。
	b.application.startupFacade = true
	return b, nil
}

// prepareBatchWork 业务作用：保存已经完成资源准备的受限目录，阶段返回后由Application冻结登记权。
// 参数说明：
// - ctx：启动预算，权限复验由所属Application负责。
// - scope：声明了全部显式资源为直接依赖的工作负载作用域。
// 返回：nil；不进入正文或开放额外路由。
func (b *Batch) prepareBatchWork(ctx context.Context, scope *Scope) error {
	b.scope = scope
	return nil
}

// Snapshot 业务作用：分别观察有限正文、Run收尾和原资源的真实完成，不把等待超时当作工作结束。
// 参数说明: 无。
// 返回：独立报告；尚无终态时ExitCode为-1，业务成功为0，信号中断为130或143，其它终态为1；原始错误仅供宿主处理。
func (b *Batch) Snapshot() BatchReport {
	if b == nil || b.application == nil {
		return BatchReport{ExitCode: -1}
	}
	b.mu.Lock()
	report := BatchReport{
		OwnerID:           b.application.id,
		Outcome:           b.outcome,
		ExitCode:          1,
		WorkStarted:       b.workStarted,
		WorkFinished:      b.workFinished,
		RunFinished:       b.runFinished,
		Stopped:           b.stopped,
		ObservationFailed: b.observationFailed,
		PrimaryErr:        b.primary,
		Signal:            b.interrupted,
	}
	controlFailed := b.controlFailed
	b.mu.Unlock()
	if report.Outcome == BatchPending || report.Outcome == BatchRunning {
		report.ExitCode = -1
	} else if report.Outcome == BatchCompleted {
		report.ExitCode = 0
	}
	if report.Signal != SignalNone {
		report.ExitCode = report.Signal.ExitCode()
		report.Outcome = BatchCanceled
		report.PrimaryErr = errors.Join(ErrBatchInterrupted, report.PrimaryErr)
	} else if controlFailed {
		report.ExitCode = 1
		report.Outcome = BatchFailed
		report.PrimaryErr = errors.Join(ErrSignalObserver, report.PrimaryErr)
	}
	lifecycle := b.application.Snapshot()
	report.ResourcesClosed = lifecycle.Closed
	report.LifecycleErr = lifecycle.Err
	report.Pending = lifecycle.Pending
	report.ShutdownDeadline = lifecycle.ShutdownDeadline
	return report
}

// String 业务作用：阻止通用格式化展开工作闭包与资源状态。
// 参数说明: 无。
// 返回：固定安全摘要。
func (b Batch) String() string {
	return "napp.Batch"
}

// GoString 业务作用：阻止详细格式化展开私有执行责任。
// 参数说明: 无。
// 返回：固定安全摘要。
func (b Batch) GoString() string {
	return b.String()
}

// LogValue 业务作用：阻止结构化日志递归读取业务闭包和错误。
// 参数说明: 无。
// 返回：固定安全字符串。
func (b Batch) LogValue() slog.Value {
	return slog.StringValue(b.String())
}
