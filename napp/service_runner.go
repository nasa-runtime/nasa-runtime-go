package napp

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"nasa/nagrpc"
)

var (
	ErrServicePlan        = errors.New("napp: invalid service runner plan")
	ErrServicePanic       = errors.New("napp: service control panicked")
	ErrServiceExit        = errors.New("napp: service control exited abnormally")
	ErrServiceObservation = errors.New("napp: service observation failed")
	ErrServicePending     = errors.New("napp: service resources remain pending")
)

// ServiceOptions 的零值使用 30 秒启动预算与共享停机预算。gRPC 停机需要时自动补足默认停机预算。
// 启动期限撤销业务资格，但仍保留真实启动回调、任务和日志责任。
type ServiceOptions struct {
	UserHook              func(context.Context, *ServiceHook) error // 在显式资源Prepare前登记有限计划及业务资源，使用原启动预算。
	Notifications         *NotificationPlan                         // 可选同代通知计划；生产能力早于UserHook，投递等待全应用就绪。
	GRPC                  *nagrpc.ServerPlan                        // 可选冻结的 gRPC 计划，初始化后绑定并参与应用就绪与停机。
	GRPCConfig            *nagrpc.ServerConfig                      // 可选分阶段 gRPC 配置，服务由 UserHook 登记；与 GRPC 互斥。
	GRPCRegistration      *GRPCRegistrationOptions                  // 可选发布受管监听器的注册提供者。
	NacosGRPCRegistration *NacosGRPCRegistrationPlan                // 可选由同代发现计划持有的内置 gRPC 注册。
	ShutdownTasks         []GracefulShutdownTask
	StartupTimeout        time.Duration
	ShutdownTimeout       time.Duration
}

// ServiceReport 分开保留首次停止、退出码和实际收尾；正常停止的退出码不被次要清理错误覆盖。
type ServiceReport struct {
	OwnerID           uint64
	Ready             bool
	Started           bool
	RunFinished       bool
	ObservationFailed bool
	ResourcesClosed   bool
	Signal            ShutdownSignal
	StopReason        StopReason
	ExitCode          int
	PrimaryErr        error
	LifecycleErr      error
	Pending           []string
	ShutdownDeadline  time.Time
}

// ServiceRunner 独占固定组件图的单次运行和一个停止控制任务；使用后不可复制，不自动接管进程信号。
type ServiceRunner struct {
	mu                *sync.Mutex
	application       *Application
	supervisor        *TaskSupervisor
	notifications     *serviceNotifications
	grpc              *serviceGRPC
	options           ServiceOptions
	claimed           bool
	started           bool
	startupReturned   bool
	runFinished       bool
	observationFailed bool
	startupDone       chan struct{}
	controlDone       chan struct{}
	runDone           chan struct{}
}

// NewServiceRunner 业务作用：冻结组件与静态声明，并为可选业务登记和三轮初始化统一持有单次Service启动与收尾责任。
// 参数说明：
// - components：显式组件，沿NewService的1024个输入及16384条依赖边边界。
// - initializers：最多256个静态初始化项，非空时占用一个组件名额。
// - tasks：最多256个明确角色的受管任务，正文必须等待自身派生工作。
// - options：可选业务登记窗口、通知、gRPC 监听及两种互斥的注册策略，以及独立启动和共享停机预算。零值采用默认预算，显式停机预算必须覆盖已声明的 gRPC 关闭阶段。
// 返回：尚未执行回调的运行器；非法计划拒绝，不监听系统信号或初始化全局日志。
func NewServiceRunner(components []Component, initializers []Initializer, tasks []ManagedTask, options ServiceOptions) (runner *ServiceRunner, err error) {
	var owned *TaskSupervisor
	defer func() {
		observed := false
		defer func() {
			if (!observed || err != nil) && owned != nil {
				owned.cancel()
			}
		}()
		observeServiceCall(0, err)
		observed = true
	}()
	if options.StartupTimeout < 0 || options.ShutdownTimeout < 0 || options.StartupTimeout > 365*24*time.Hour || options.ShutdownTimeout > 365*24*time.Hour {
		return nil, ErrServicePlan
	}
	if options.StartupTimeout == 0 {
		options.StartupTimeout = 30 * time.Second
	}
	if options.Notifications != nil {
		if options.Notifications.state == nil {
			return nil, ErrNotificationConfigInvalid
		}
		// 原私有计划在任何后续构造观察之前捕获，公开句柄重赋不能替换本代声明。
		plan := *options.Notifications
		options.Notifications = &plan
	}
	var grpc *serviceGRPC
	var grpcDrain time.Duration
	if options.GRPC != nil {
		if _, err := options.GRPC.ManagedMemoryBytes(); err != nil {
			return nil, errors.Join(ErrServicePlan, err)
		}
		grpcDrain = options.GRPC.DrainTimeout()
		grpc = &serviceGRPC{
			plan:    *options.GRPC,
			usesTLS: options.GRPC.UsesTLS(),
		}
		options.GRPC = nil
	}
	if options.GRPCConfig != nil {
		if grpc != nil {
			return nil, ErrServicePlan
		}
		registry, err := nagrpc.NewServerRegistry(*options.GRPCConfig)
		if err != nil {
			return nil, errors.Join(ErrServicePlan, err)
		}
		grpcDrain = options.GRPCConfig.DrainTimeout
		grpc = &serviceGRPC{
			registry: registry,
			usesTLS:  options.GRPCConfig.UsesTLS(),
		}
		options.GRPCConfig = nil
		if options.UserHook == nil {
			// 没有业务登记窗口时只接受能直接封口的配置，空业务目录不得进入启动。
			if err := grpc.sealServices(); err != nil {
				return nil, errors.Join(ErrServicePlan, err)
			}
		}
	}
	if plan := options.NacosGRPCRegistration; plan != nil {
		if grpc == nil || options.GRPCRegistration != nil || plan.client == nil {
			return nil, ErrServicePlan
		}
		frozen := *plan
		grpc.nacos = &frozen
		options.NacosGRPCRegistration = nil
	}
	if options.GRPCRegistration != nil {
		if grpc == nil {
			return nil, ErrServicePlan
		}
		registration, err := newServiceGRPCRegistration(grpc, *options.GRPCRegistration)
		if err != nil {
			return nil, err
		}
		grpc.registration = registration
		options.GRPCRegistration = nil
	}
	var minimumShutdown time.Duration
	if grpc != nil {
		minimumShutdown = grpcDrain + grpcShutdownTailBudget
		if grpc.registration != nil {
			minimumShutdown += grpcRegistrationStopBudget
		}
		if grpc.nacos != nil {
			minimumShutdown += grpc.nacos.shutdownReserve()
		}
	}
	if options.ShutdownTimeout == 0 {
		options.ShutdownTimeout = max(30*time.Second, minimumShutdown)
	} else if options.ShutdownTimeout < minimumShutdown {
		// 应用必须先保证注销和监听排干都能完成，否则拒绝交付可启动的计划。
		return nil, errors.Join(ErrServicePlan, ErrGRPCShutdownBudget)
	}
	components, shutdownTasks, err := withShutdownTaskRegistration(components, options.ShutdownTasks, options.UserHook != nil)
	if err != nil {
		return nil, err
	}
	options.ShutdownTasks = nil
	components, hook, err := withServiceHook(components, options.UserHook)
	if err != nil {
		return nil, err
	}
	if hook != nil {
		hook.shutdownTasks = shutdownTasks
		hook.grpc = grpc
	}
	components, tasks, notifications, err := withServiceNotifications(components, tasks, hook, options.Notifications)
	if err != nil {
		return nil, err
	}
	options.Notifications = nil
	options.UserHook = nil
	a, supervisor, err := newServiceWithInitializers(components, initializers, tasks, hook, grpc)
	if err != nil {
		return nil, err
	}
	owned = supervisor
	if grpc != nil {
		grpc.application = a
		supervisor.startupGRPC = true
		supervisor.startupGRPCRegistration = grpc.registration != nil
	}
	a.shutdownTasks = shutdownTasks
	if shutdownTasks != nil {
		shutdownTasks.application = a
	}
	if err := a.SetShutdownTimeout(options.ShutdownTimeout); err != nil {
		return nil, err
	}
	// 本门面在Run原栈的最终defer保存异常首因并执行收尾，内层Start只负责真实启动屏障，避免通用错误覆盖Service结局。
	a.startupFacade = true
	return &ServiceRunner{
		mu:            new(sync.Mutex),
		application:   a,
		supervisor:    supervisor,
		notifications: notifications,
		grpc:          grpc,
		options:       options,
		startupDone:   make(chan struct{}),
		controlDone:   make(chan struct{}),
		runDone:       make(chan struct{}),
	}, nil
}

// Snapshot 业务作用：观察原运行的首次停止及真实完成，避免将退出码或等待期限当成依赖已关闭。
// 参数说明: 无。
// 返回：独立状态和待关闭名称副本；尚未停止为-1，显式停止或首次信号为0，启动或关键失败为1。
func (r *ServiceRunner) Snapshot() ServiceReport {
	if r == nil || r.application == nil {
		return ServiceReport{ExitCode: -1}
	}
	r.mu.Lock()
	report := ServiceReport{
		Started:           r.started,
		RunFinished:       r.runFinished,
		ObservationFailed: r.observationFailed,
		ExitCode:          -1,
	}
	r.mu.Unlock()
	state := r.application.Snapshot()
	report.OwnerID, report.Ready = state.OwnerID, state.Ready
	report.ResourcesClosed, report.Pending = state.Closed, state.Pending
	report.StopReason, report.PrimaryErr, report.LifecycleErr = state.StopReason, state.StopErr, state.Err
	report.ShutdownDeadline = state.ShutdownDeadline
	report.Signal = state.Signal
	if state.StopReason != StopNone {
		report.ExitCode = 1
		if state.StopReason == StopRequested || state.StopReason == StopSignal {
			report.ExitCode = 0
		}
	}
	return report
}

// Gate 业务作用：为显式资源和调度适配提供同一生命周期准入，不暴露应用启动或资源关闭权。
// 参数说明: 无。
// 返回：共享Gate；动态健康业务应使用Admit，零值返回nil。
func (r *ServiceRunner) Gate() *Gate {
	if r == nil || r.application == nil {
		return nil
	}
	return r.application.Gate()
}

// Admit 业务作用：将短本地业务受理与生命周期和已绑定依赖证据复验线性化。
// 参数说明：
// - accept：非阻塞受理动作，不得I/O或重入运行器、Gate及readiness目录。
// 返回：沿Application.Admit的就绪或关闭结果，不授予后续外部副作用永久资格。
func (r *ServiceRunner) Admit(accept func() error) error {
	if r == nil || r.application == nil {
		observeServiceCall(1, ErrServicePlan)
		return ErrServicePlan
	}
	return r.application.Admit(accept)
}

// AttachReadiness 业务作用：在启动之前将固定依赖目录绑定到本次Service实例。
// 参数说明：
// - registry：只属于本应用的目录，监测通过受管任务发布证据。
// 返回：沿Application.AttachReadiness的绑定结果；调用者须在Run前完成接线。
func (r *ServiceRunner) AttachReadiness(registry *ReadinessRegistry) error {
	if r == nil || r.application == nil {
		observeServiceCall(0, ErrServicePlan)
		return ErrServicePlan
	}
	return r.application.AttachReadiness(registry)
}

// TaskState 业务作用：观察固定常驻任务的实际结局，不将任务组完成等同于应用资源退出。
// 参数说明: 无。
// 返回：任务列表与错误的独立观察；未启动的任务保持Pending。
func (r *ServiceRunner) TaskState() TaskSupervisorState {
	if r == nil || r.supervisor == nil {
		return TaskSupervisorState{}
	}
	return r.supervisor.Snapshot()
}

// String 业务作用：阻止格式化展开任务闭包及应用内部错误引用。
// 参数说明: 无。
// 返回：固定安全摘要。
func (r ServiceRunner) String() string {
	return "napp.ServiceRunner"
}

// GoString 业务作用：阻止详细格式化暴露控制通道与任务内容。
// 参数说明: 无。
// 返回：固定安全摘要。
func (r ServiceRunner) GoString() string {
	return r.String()
}

// LogValue 业务作用：阻止结构化日志递归读取运行器资源和错误。
// 参数说明: 无。
// 返回：固定安全字符串。
func (r ServiceRunner) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
