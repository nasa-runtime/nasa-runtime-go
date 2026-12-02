package napp

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"

	"nasa/nalog"
)

const (
	MaxInitializers        = 256
	MaxInitializerRequires = 32
	initializerComponent   = "napp.initializers"
)

var (
	ErrInitializerPlan  = errors.New("napp: invalid initializer plan")
	ErrInitializerPanic = errors.New("napp: initializer panicked")
)

// Initializer 是可登记清理责任的有限三阶段初始化；Hosted在Service内还可暂存任务及登记就绪项，阶段回调须等待自身派生操作且不能使用Goexit。
type Initializer struct {
	Name string
	Kind InitializerKind
	// Factory在资源准备后按Order、Name串行选择实例；与本项直接回调互斥，nil实例表示禁用。
	Factory func(context.Context, *Scope) (*InitializerInstance, error)
	// Order只裁决当前无前置依赖的节点，越小越先；零值为0，同优先级按Name排序。
	Order      int32
	Requires   []string
	Before     func(context.Context, *Scope) error
	Initialize func(context.Context, *Scope) error
	After      func(context.Context, *Scope) error
	// Close在本项开始进入Before后取得部分初始化的回收责任；nil表示没有自有副作用。
	Close func() error
}

type initializerEntry struct {
	spec     Initializer
	touched  bool
	released bool
	id       int
	faults   [5]nalog.EventGate
}

// initializerPlan的阶段和关闭串行执行；清理登记可在当次阶段内并发，未退出的阶段及登记始终阻止关闭。
type initializerPlan struct {
	cleanupMu   sync.Mutex
	cleanups    []*initializerCleanup
	application *Application
	entries     []*initializerEntry
	ownerID     uint64
	supervisor  *TaskSupervisor
}

// NewServiceWithInitializers 业务作用：在全部显式组件准备后、任何组件Start和Service任务之前执行固定初始化屏障。
// 参数说明：
// - components：显式资源组件；非空初始化计划占一个内部组件名额，输入最多1023个。
// - initializers：最多256项有限初始化，可选条件工厂先选择实例，启用项三轮共用按依赖、Order、Name确定的顺序。
// - tasks：沿NewService合同冻结的静态Critical或Background任务，与Hosted暂存任务共享256项总量。
// 返回：尚未启动的Application和任务观察器；任一初始化失败均保持业务关闭并回收已交付工厂实例、已进入的直接初始化及资源。
func NewServiceWithInitializers(components []Component, initializers []Initializer, tasks []ManagedTask) (application *Application, supervisor *TaskSupervisor, err error) {
	return newServiceWithInitializers(components, initializers, tasks, nil, nil)
}

// newServiceWithInitializers 业务作用：冻结Service资源与初始化器的依赖顺序，使受管监听器在初始化后绑定并先于依赖排干。
// 参数说明：
// - components：已包含可选登记窗口组件的固定资源图。
// - initializers：在构造时已经完整可校验的静态声明。
// - tasks：固定受管任务，与后续Hosted任务共用容量。
// - hook：仅ServiceRunner可提供的有限登记窗口，nil保留静态入口行为。
// - grpc：可选的固定 gRPC 计划与监听器所有权。
// 返回：尚未启动的Application和监督器；有登记窗口时保留初始化屏障，监听器启用时预留关键就绪项。
func newServiceWithInitializers(components []Component, initializers []Initializer, tasks []ManagedTask, hook *ServiceHook, grpc *serviceGRPC) (application *Application, supervisor *TaskSupervisor, err error) {
	defer func() {
		observeInitializerPlan(err)
	}()
	plan, err := freezeInitializers(initializers)
	if err != nil {
		return nil, nil, err
	}
	if len(plan.entries) == 0 && hook == nil && grpc == nil {
		return NewService(components, tasks)
	}
	hasReadiness := hook != nil || grpc != nil
	if hook != nil {
		hook.plan = plan
	}
	for _, entry := range plan.entries {
		if entry.spec.Kind == HostedInitializer {
			hasReadiness = true
			break
		}
	}
	var readiness *ReadinessRegistry
	if hasReadiness {
		var definitions []ReadinessDependency
		if grpc != nil {
			policy := ReadinessPolicy{
				AffectsReady:      true,
				FailureThreshold:  1,
				RecoveryThreshold: 1,
			}
			definitions = []ReadinessDependency{{
				Component: serviceGRPCName,
				Name:      serviceGRPCName,
				Policy:    policy,
			}}
			if grpc.usesTLS {
				definitions = append(definitions, ReadinessDependency{
					Component: serviceGRPCName,
					Name:      serviceGRPCTLSName,
					Policy:    policy,
				})
			}
			if grpc.registration != nil {
				definitions = append(definitions, ReadinessDependency{
					Component: serviceGRPCName,
					Name:      serviceGRPCRegistrationName,
					Policy:    policy,
				})
			}
		}
		readiness, err = NewReadinessRegistry(definitions)
		if err != nil {
			return nil, nil, err
		}
	}
	if len(plan.entries) != 0 || hook != nil {
		dependencies, err := initializerDependencies(components)
		if err != nil {
			return nil, nil, err
		}
		components = append(append([]Component(nil), components...), Component{
			Name:          initializerComponent,
			Dependencies:  dependencies,
			Prepare:       plan.prepareInitializers,
			StopAdmission: plan.stopInitializerTasks,
			Drain:         plan.drainInitializerTasks,
			Close:         plan.closeInitializers,
		})
	}
	if grpc != nil {
		// 监听器依赖完整初始化器 owner，逆序收尾时先结束 RPC，再释放 Handler 可用的初始化资源。
		components, tasks, err = grpc.assemble(components, tasks, readiness)
		if err != nil {
			return nil, nil, err
		}
	}
	application, supervisor, err = NewService(components, tasks)
	if err == nil {
		plan.application = application
		plan.supervisor = supervisor
		if hook != nil {
			hook.application = application
		}
		if grpc != nil && grpc.registration != nil {
			application.grpcRegistrationStartup = true
			if application.discoveryChanged == nil {
				application.discoveryChanged = make(chan struct{}, 1)
			}
			grpc.registration.readiness.markRegistrationOutput(application.discoveryChanged)
		}
		if readiness != nil {
			// 私有目录在交付应用前绑定本代；固定监听器占据首批条目，后续只有当前 Hosted 阶段能增项。
			readiness.applicationID = application.id
			application.initializerReadiness = readiness
		}
	}
	return application, supervisor, err
}

// NewBatchWithInitializers 业务作用：在全部资源准备后、有限Batch正文之前执行相同的三轮初始化屏障。
// 参数说明：
// - resources：显式Batch资源，非空初始化计划时最多1023个。
// - initializers：冻结的一次性初始化及条件工厂，不允许Hosted声明或运行期动态注册。
// - workload：资源及全部初始化成功后才执行的唯一有限正文。
// - options：沿NewBatch的独立启动预算与首次停止起算的共享停机预算。
// 返回：尚未运行的Batch；非法声明在任何回调前拒绝，条件选择后的缺失依赖或环在屏障前拒绝，运行结果与关闭责任沿Batch合同。
func NewBatchWithInitializers(resources []BatchResource, initializers []Initializer, workload func(context.Context, *Scope) error, options BatchOptions) (batch *Batch, err error) {
	defer func() {
		observeInitializerPlan(err)
	}()
	if len(initializers) > MaxInitializers {
		return nil, ErrInitializerPlan
	}
	for _, spec := range initializers {
		// Batch不能拥有常驻任务，即使条件工厂最终禁用也不能改变声明的运行模式。
		if spec.Kind == HostedInitializer {
			return nil, ErrInitializerMode
		}
	}
	plan, err := freezeInitializers(initializers)
	if err != nil {
		return nil, err
	}
	if len(plan.entries) == 0 {
		return NewBatch(resources, workload, options)
	}
	if len(resources) > 1023 {
		return nil, ErrInitializerPlan
	}
	components := make([]Component, len(resources))
	for index, resource := range resources {
		components[index].Name = resource.Name
		components[index].Dependencies = resource.Dependencies
	}
	dependencies, err := initializerDependencies(components)
	if err != nil {
		return nil, err
	}
	if options.MetricsExporter != nil {
		// 遥测初始化时先取得同代指标目录的选用权，实际目录仍等所有初始化器完成后才构造。
		dependencies = append(dependencies, options.MetricsExporter.Name)
	}
	owned := append([]BatchResource(nil), resources...)
	owned = append(owned, BatchResource{
		Name:         initializerComponent,
		Dependencies: dependencies,
		Prepare:      plan.prepareInitializers,
		Close:        plan.closeInitializers,
	})
	batch, err = NewBatch(owned, workload, options)
	if err == nil {
		plan.application = batch.application
	}
	return batch, err
}

// initializerDependencies 业务作用：把初始化owner固定在全部资源准备之后，避免遗漏未被单项显式提及的资源屏障。
// 参数说明：
// - components：仍由最终Application构造器验证完整依赖图的资源列表。
// 返回：独立的直接依赖名称列表；容量、保留名称或总输入边界非法时拒绝，不执行资源回调。
func initializerDependencies(components []Component) ([]string, error) {
	if len(components) > 1023 {
		return nil, ErrInitializerPlan
	}
	dependencies := make([]string, len(components))
	edges := len(components)
	for index, component := range components {
		if component.Name == initializerComponent || len(component.Dependencies) > 16384-edges {
			return nil, ErrInitializerPlan
		}
		edges += len(component.Dependencies)
		dependencies[index] = component.Name
	}
	return dependencies, nil
}

// freezeInitializers 业务作用：在资源I/O前冻结有界初始化身份和回调，固定声明顺序并检查能够提前判定的依赖约束。
// 参数说明：
// - initializers：全部声明的初始化和条件工厂，名称为1至128字节小写ASCII、数字、下划线、连字符或点。
// 返回：独立计划；重复、未声明依赖、自依赖及超限统一拒绝；无工厂时同时检查环，有工厂时在启用集合确定后检查环，不调用业务闭包。
func freezeInitializers(initializers []Initializer) (plan *initializerPlan, err error) {
	if len(initializers) > MaxInitializers {
		return nil, ErrInitializerPlan
	}
	frozen := make([]Initializer, len(initializers))
	conditional := false
	byName := make(map[string]int, len(initializers))
	for index, spec := range initializers {
		var err error
		spec, err = freezeInitializerDeclaration(spec)
		if err != nil {
			return nil, err
		}
		conditional = conditional || spec.Factory != nil
		if _, exists := byName[spec.Name]; exists {
			return nil, ErrInitializerPlan
		}
		byName[spec.Name] = index
		frozen[index] = spec
	}
	for _, spec := range frozen {
		for _, dependency := range spec.Requires {
			if _, exists := byName[dependency]; !exists {
				return nil, ErrInitializerPlan
			}
		}
	}
	sort.Slice(frozen, func(i, j int) bool {
		return frozen[i].Order < frozen[j].Order || frozen[i].Order == frozen[j].Order && frozen[i].Name < frozen[j].Name
	})
	entries := make([]*initializerEntry, len(frozen))
	for index, spec := range frozen {
		entries[index] = &initializerEntry{
			spec: spec,
			id:   index,
		}
	}
	if !conditional {
		entries, err = orderInitializers(entries)
		if err != nil {
			return nil, err
		}
		for index, entry := range entries {
			entry.id = index
		}
	}
	return &initializerPlan{entries: entries}, nil
}

// freezeInitializerDeclaration 业务作用：独立冻结单个初始化声明，使Service登记与静态构造共用元数据边界。
// 参数说明：
// - spec：尚未调用任何业务工厂的原声明。
// 返回：私有名称及依赖副本；非法模式、名称、依赖或双重关闭来源拒绝，跨声明依赖由完整计划校验。
func freezeInitializerDeclaration(spec Initializer) (Initializer, error) {
	if (spec.Kind != OneShotInitializer && spec.Kind != HostedInitializer) || !validInitializerName(spec.Name) || len(spec.Requires) > MaxInitializerRequires {
		return Initializer{}, ErrInitializerPlan
	}
	// 单一实例只能有一个最终关闭owner，禁止同时配置直接回调与工厂交付回调。
	if spec.Factory != nil && (spec.Before != nil || spec.Initialize != nil || spec.After != nil || spec.Close != nil) {
		return Initializer{}, ErrInitializerPlan
	}
	spec.Name = strings.Clone(spec.Name)
	spec.Requires = append([]string(nil), spec.Requires...)
	seen := make(map[string]bool, len(spec.Requires))
	for index, dependency := range spec.Requires {
		if !validInitializerName(dependency) || dependency == spec.Name || seen[dependency] {
			return Initializer{}, ErrInitializerPlan
		}
		seen[dependency] = true
		spec.Requires[index] = strings.Clone(dependency)
	}
	return spec, nil
}

// validInitializerName 业务作用：限制初始化身份的大小和字符集合，避免不受限名称进入依赖计划。
// 参数说明：
// - name：不可自动改写的初始化名称。
// 返回：仅1至128字节小写ASCII、数字、下划线、连字符和点合法。
func validInitializerName(name string) bool {
	if len(name) == 0 || len(name) > 128 {
		return false
	}
	for index := range len(name) {
		value := name[index]
		if !(value >= 'a' && value <= 'z' || value >= '0' && value <= '9' || value == '_' || value == '-' || value == '.') {
			return false
		}
	}
	return true
}
