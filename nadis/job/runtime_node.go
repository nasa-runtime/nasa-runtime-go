package job

import (
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"

	"nasa/nalog"
)

var (
	ErrRuntimeNode             = errors.New("nadis/job: runtime node declaration rejected")
	ErrRuntimeNodeBusy         = errors.New("nadis/job: runtime node owner still active")
	ErrRuntimeNodeStopped      = errors.New("nadis/job: runtime node admission closed")
	ErrRuntimeNodeSubscription = errors.New("nadis/job: runtime node requires current acknowledged subscription")
	ErrRuntimeNodeUnknown      = errors.New("nadis/job: runtime node control exited unexpectedly")
	ErrRuntimeNodeUnsettled    = errors.New("nadis/job: runtime node requires reconciliation")
)

var runtimeNodeSequence atomic.Uint64

type RuntimeNode struct {
	state *runtimeNodeState
}

type RuntimeNodeStatus struct {
	Started          bool
	Active           bool
	Ready            bool
	Paused           bool
	Stopped          bool
	Starting         bool
	Cleaning         bool
	Calling          bool
	ControlActive    int
	OrdinaryWorkers  int
	FanoutWorkers    int
	Registered       int
	Inflight         int
	CleanupPending   bool
	HeartbeatPending bool
	Unregistered     bool
	Unsettled        bool
}

type runtimeNodeState struct {
	profile                    *runtimeProfileState
	registry                   *executorRegistryState
	domain                     *runtimeHandlerExecutorState
	consumer                   *dispatchConsumerState
	notifications              *fanoutNotificationConsumerState
	heartbeat                  *heartbeatLoopState
	dispatch                   *dispatchLoopState
	signals                    *fanoutSignalLoopState
	maintenance                *maintenanceLoopState
	fanoutMonitor              *FanoutMonitor
	fanoutRoots                *HandlerCatalog
	subscriptionPlan           *fanoutSubscriptionPlanState
	managedSubscription        *FanoutSubscription
	admission                  *ordinaryAdmission
	mu                         sync.Mutex
	id                         uint64
	started                    bool
	active                     bool
	starting                   bool
	ready                      bool
	cleaning                   bool
	calling                    bool
	control                    int
	touched                    bool
	cleanup                    bool
	cleanupAttempted           bool
	subscriptionCleanupPending bool
	unsettled                  bool
	idle                       chan struct{}
	events                     [10]nalog.EventGate
}

// NewRuntimeNode 业务作用：装配当前节点的唯一登记、共同业务容量、跨槽任务协调及同一准入保护。
// 参数说明：
// - bindings：本profile的非空冻结Handler集合，完整身份相同且任务与Worker跨角色唯一。
// - subscription：存在Fanout角色时借用的同profile及身份订阅，无Fanout时必须为空。
// - ordinaryWorkers：普通角色的固定轮询worker数，角色缺席时必须为零。
// - fanoutWorkers：Fanout角色的固定信号处理worker数，角色缺席时必须为零。
// 返回：纯内存且未启动的单生命期节点；角色、来源、容量、订阅或维护边界不成立整体拒绝。不登记、Open订阅、启动后台或接管客户端关闭。
func (p *RuntimeProfile) NewRuntimeNode(bindings []HandlerBinding, subscription *FanoutSubscription, ordinaryWorkers, fanoutWorkers int) (*RuntimeNode, error) {
	catalog, err := p.NewRuntimeHandlerCatalog(bindings)
	if err != nil {
		return nil, errors.Join(ErrRuntimeNode, err)
	}
	// 缺席角色不能引入业务消费者，仅普通角色的节点也不能接管额外订阅。
	if catalog.state.ordinary == nil && ordinaryWorkers != 0 || catalog.state.fanout == nil && (fanoutWorkers != 0 || subscription != nil) {
		return nil, ErrRuntimeNode
	}
	domain, err := catalog.NewRenewingHandlerExecutor()
	if err != nil {
		return nil, errors.Join(ErrRuntimeNode, err)
	}
	registry := &ExecutorRegistry{state: catalog.state.registry}
	admission := registry.state.admission
	if admission == nil {
		admission = &ordinaryAdmission{done: make(chan struct{})}
	}
	// 完整私有图尚未交付，先安装同一保护再创建消费者，所有阶段才能在Raw慢日志之前同步关门。
	registry.state.admission, domain.state.admission = admission, admission
	s := &runtimeNodeState{
		profile:   p.state,
		registry:  registry.state,
		domain:    domain.state,
		admission: admission,
		id:        runtimeNodeSequence.Add(1),
		idle:      make(chan struct{}),
	}
	// 普通角色也可以承担跨槽看门；任务执行仍由各自登记和真实本地绑定授权。
	s.fanoutMonitor, err = p.newFanoutMonitor(catalog.state.fanout)
	if err != nil {
		return nil, errors.Join(ErrRuntimeNode, err)
	}
	if catalog.state.ordinary != nil {
		s.fanoutRoots = &HandlerCatalog{state: catalog.state.ordinary}
	}
	if catalog.state.fanout != nil {
		consumer, err := domain.NewNotificationConsumer()
		if err != nil {
			return nil, errors.Join(ErrRuntimeNode, err)
		}
		heartbeat, err := registry.NewFanoutHeartbeatSupervisor(subscription)
		if err != nil {
			return nil, errors.Join(ErrRuntimeNode, err)
		}
		signals, err := consumer.NewSignalLoop(heartbeat, fanoutWorkers)
		if err != nil {
			return nil, errors.Join(ErrRuntimeNode, err)
		}
		signals.state.retryReady = true
		s.notifications, s.heartbeat, s.signals = consumer.state, heartbeat.state, signals.state
	} else {
		heartbeat, err := registry.NewHeartbeatLoop()
		if err != nil {
			return nil, errors.Join(ErrRuntimeNode, err)
		}
		s.heartbeat = heartbeat.state
	}
	if catalog.state.ordinary != nil {
		consumer, err := domain.NewDispatchConsumer()
		if err != nil {
			return nil, errors.Join(ErrRuntimeNode, err)
		}
		consumer.state.executor.admission = admission
		var dispatch *DispatchLoop
		if s.heartbeat.recoverable {
			dispatch, err = consumer.NewSupervisedDispatchLoop(&FanoutHeartbeatSupervisor{state: s.heartbeat}, ordinaryWorkers)
		} else {
			dispatch, err = consumer.NewDispatchLoop(ordinaryWorkers)
		}
		if err != nil {
			return nil, errors.Join(ErrRuntimeNode, err)
		}
		dispatch.state.readRetry = make([]dispatchReadRetry, len(dispatch.state.nextPoll))
		declarations := make([]*ExecutorDeclaration, 0, len(catalog.state.ordinary.ordered))
		for _, binding := range catalog.state.ordinary.ordered {
			declarations = append(declarations, &ExecutorDeclaration{state: binding.declaration})
		}
		maintenance, err := p.newMaintenanceLoop(declarations, true)
		if err != nil {
			return nil, errors.Join(ErrRuntimeNode, err)
		}
		maintenance.state.admission = admission
		consumer.state.executor.maintenance = maintenance.state
		maintenance.state.schedule.admission, maintenance.state.recovery.admission = admission, admission
		s.consumer, s.dispatch, s.maintenance = consumer.state, dispatch.state, maintenance.state
	}
	close(s.idle)
	return &RuntimeNode{state: s}, nil
}

// NewRuntimeNodeWithSubscriptionPlan 业务作用：让运行节点拥有 Fanout 订阅的建立、断线换代和退出，由完整确认保护登记资格。
// 参数说明：
// - bindings：同私有 RuntimeProfile 和节点身份的 Handler 声明集合，至少包含一个 Fanout 声明。
// - plan：冻结全部固定桶频道的同来源、同节点订阅计划。
// - ordinaryWorkers：普通角色的固定消费 worker 数，角色缺席时为零。
// - fanoutWorkers：Fanout 角色的固定消费 worker 数。
// 返回：纯内存的单生命期节点，来源、身份或角色不符时拒绝。运行节点关闭自己建立的订阅，客户端仍由调用方管理。
func (p *RuntimeProfile) NewRuntimeNodeWithSubscriptionPlan(bindings []HandlerBinding, plan *FanoutSubscriptionPlan, ordinaryWorkers, fanoutWorkers int) (*RuntimeNode, error) {
	subscription, err := plan.NewSubscription()
	if err != nil {
		return nil, errors.Join(ErrRuntimeNode, err)
	}
	node, err := p.NewRuntimeNode(bindings, subscription, ordinaryWorkers, fanoutWorkers)
	if err != nil {
		return nil, err
	}
	node.state.managedSubscription = subscription
	node.state.subscriptionPlan = plan.state
	node.state.signals.startPaused = true
	return node, nil
}

// String 业务作用：默认格式化不展开节点身份、声明、订阅及处理中的业务材料。
// 参数说明: 无。
// 返回：固定节点类别，状态须显式Snapshot读取。
func (n RuntimeNode) String() string {
	return "job.RuntimeNode"
}

// GoString 业务作用：详细格式化保持节点私有装配和清理材料不透明。
// 参数说明: 无。
// 返回：固定类别文本，不触发登记或业务控制。
func (n RuntimeNode) GoString() string {
	return n.String()
}

// LogValue 业务作用：结构日志不因展开节点而泄漏身份或取得任何业务权威。
// 参数说明: 无。
// 返回：固定类别属性，不读取远端状态。
func (n RuntimeNode) LogValue() slog.Value {
	return slog.StringValue(n.String())
}
