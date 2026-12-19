package job

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"

	"nasa/nalog"
)

var (
	ErrOrdinaryNode          = errors.New("nadis/job: ordinary node declaration rejected")
	ErrOrdinaryNodeBusy      = errors.New("nadis/job: ordinary node owner still active")
	ErrOrdinaryNodeStopped   = errors.New("nadis/job: ordinary node admission closed")
	ErrOrdinaryNodeUnknown   = errors.New("nadis/job: ordinary node control exited unexpectedly")
	ErrOrdinaryNodeUnsettled = errors.New("nadis/job: ordinary node requires reconciliation")
)

var ordinaryNodeSequence atomic.Uint64

type OrdinaryNode struct {
	state *ordinaryNodeState
}

type OrdinaryNodeStatus struct {
	Started        bool
	Active         bool
	Ready          bool
	Stopped        bool
	Starting       bool
	Cleaning       bool
	Calling        bool
	Workers        int
	Inflight       int
	Registered     int
	CleanupPending bool
	Unregistered   bool
	Unsettled      bool
}

type ordinaryNodeState struct {
	profile          *runtimeProfileState
	registry         *executorRegistryState
	consumer         *dispatchConsumerState
	heartbeat        *heartbeatLoopState
	dispatch         *dispatchLoopState
	maintenance      *maintenanceLoopState
	admission        *ordinaryAdmission
	mu               sync.Mutex
	id               uint64
	started          bool
	active           bool
	starting         bool
	ready            bool
	cleaning         bool
	calling          bool
	touched          bool
	cleanup          bool
	cleanupAttempted bool
	idle             chan struct{}
	events           [9]nalog.EventGate
}

// NewOrdinaryNode 业务作用：冻结普通节点的私有登记、心跳、消费与持久维护计划，使阶段保护共同关闭后续业务准入。
// 参数说明：
// - bindings：1至MaxExecutorDeclarations个本profile原普通声明及非nil同步Handler，身份相同，任务与Worker均唯一；构造期间不得并发改写。
// - workers：1至min(MaxDispatchLoopWorkers, ExecutorCapacity)的固定消费worker数，不扩大原总容量或Handler容量。
// 返回：纯内存、未启动且不拥有客户端的单生命期节点；来源、配置、角色或维护预算不成立整体拒绝。共享定义及能力探测由宿主显式管理，不创建Fanout订阅、分片领导权或完成清理器。
func (p *RuntimeProfile) NewOrdinaryNode(bindings []HandlerBinding, workers int) (*OrdinaryNode, error) {
	catalog, err := p.NewHandlerCatalog(bindings)
	if err != nil {
		return nil, errors.Join(ErrOrdinaryNode, err)
	}
	consumer, err := catalog.NewDispatchConsumer()
	if err != nil {
		return nil, errors.Join(ErrOrdinaryNode, err)
	}
	dispatch, err := consumer.NewDispatchLoop(workers)
	if err != nil {
		return nil, errors.Join(ErrOrdinaryNode, err)
	}
	dispatch.state.readRetry = make([]dispatchReadRetry, len(dispatch.state.nextPoll))
	registry := &ExecutorRegistry{state: catalog.state.registry}
	heartbeat, err := registry.NewHeartbeatLoop()
	if err != nil {
		return nil, errors.Join(ErrOrdinaryNode, err)
	}
	declarations := make([]*ExecutorDeclaration, 0, len(catalog.state.ordered))
	for _, binding := range catalog.state.ordered {
		declarations = append(declarations, &ExecutorDeclaration{state: binding.declaration})
	}
	maintenance, err := p.newMaintenanceLoop(declarations, true)
	if err != nil {
		return nil, errors.Join(ErrOrdinaryNode, err)
	}
	admission := &ordinaryAdmission{done: make(chan struct{})}
	registry.state.admission = admission
	consumer.state.admission, consumer.state.executor.admission = admission, admission
	maintenance.state.admission = admission
	consumer.state.executor.maintenance = maintenance.state
	maintenance.state.schedule.admission, maintenance.state.recovery.admission = admission, admission
	idle := make(chan struct{})
	close(idle)
	return &OrdinaryNode{state: &ordinaryNodeState{
		profile:     p.state,
		registry:    registry.state,
		consumer:    consumer.state,
		heartbeat:   heartbeat.state,
		dispatch:    dispatch.state,
		maintenance: maintenance.state,
		admission:   admission,
		id:          ordinaryNodeSequence.Add(1),
		idle:        idle,
	}}, nil
}

// Run 业务作用：监督完整登记和首次心跳后才开放普通业务，先关闭新准入并保留心跳直到真实排干，最后尝试一次独立注销。
// 参数说明：
// - ctx：节点生命期的协作取消及可选总期限；启动与注销各有独立最多30秒预算。
// 返回：正常停止且完整清理时成功；启动、子阶段或注销失败保留固定类别。未知任务结局或未确认注销附ErrOrdinaryNodeUnsettled；取消及等待超时不释放仍活动的业务、调用或日志责任。
func (n *OrdinaryNode) Run(ctx context.Context) (err error) {
	if n == nil || n.state == nil {
		return ErrOrdinaryNode
	}
	if ctx == nil || ctx.Err() != nil {
		return ErrLayoutContext
	}
	s := n.state
	if err = s.reserveOrdinaryNode(); err != nil {
		s.observeOrdinaryNode(err, false)
		return err
	}
	defer s.finishOrdinaryNode()
	err = s.runOrdinaryNode(ctx)
	status, _ := n.Snapshot()
	if status.Unsettled {
		err = errors.Join(err, ErrOrdinaryNodeUnsettled)
	}
	s.observeOrdinaryNode(err, true)
	return err
}

// reserveOrdinaryNode 业务作用：在任何登记或日志前保留同profile唯一节点及持久维护归属，竞争失败不影响健康owner。
// 参数说明: 无。
// 返回：取得单生命期责任为nil；其它节点、独立维护或已启动句柄拒绝，不执行任何Redis命令。
func (s *ordinaryNodeState) reserveOrdinaryNode() error {
	p := s.profile
	p.maintenanceMu.Lock()
	defer p.maintenanceMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.admission.closed() || s.started && !s.active {
		return ErrOrdinaryNodeStopped
	}
	// 两种节点不能同时发布同profile的周期维护或能力，即使它们持有独立的构造句柄。
	if s.active || p.ordinaryNode != nil || p.runtimeNode != nil || p.maintenanceLoop != nil {
		return ErrOrdinaryNodeBusy
	}
	// 唯一占用覆盖启动、真实排干、注销和最终日志，不能按取消或迟到回执提前交接。
	p.ordinaryNode = s
	s.started, s.active, s.starting = true, true, true
	s.idle = make(chan struct{})
	return nil
}

// StopAdmission 业务作用：不可逆关闭节点所有阶段的新业务准入，保持已经受理业务及续租的真实退出责任。
// 参数说明: 无。
// 返回：本地共同保护先于日志生效，重复调用幂等；不撤销排干心跳、不伪造注销或关闭借用客户端。
func (n *OrdinaryNode) StopAdmission() error {
	if n == nil || n.state == nil {
		return ErrOrdinaryNode
	}
	s := n.state
	if s.admission.close() {
		jobLogger.Info("RedisJob ordinary node admission stopped", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "node_id", s.id, "operation", "ordinary_node")
	}
	return nil
}

// finishOrdinaryNode 业务作用：节点所有实际子owner、控制调用、清理及最终日志退出后才交还同profile占用。
// 参数说明: 无。
// 返回：发布本生命期idle，不清除持久未知事实、不重新开放门禁或释放借用客户端。
func (s *ordinaryNodeState) finishOrdinaryNode() {
	s.profile.maintenanceMu.Lock()
	s.mu.Lock()
	if s.profile.ordinaryNode == s {
		s.profile.ordinaryNode = nil
	}
	s.active, s.starting, s.ready, s.cleaning, s.calling = false, false, false, false, false
	close(s.idle)
	s.mu.Unlock()
	s.profile.maintenanceMu.Unlock()
}

// Wait 业务作用：等待节点所有真实责任及日志排干，保留任务未知与节点元数据的独立核对责任。
// 参数说明：
// - ctx：本次等待预算，可无deadline；尚未Run时idle不构成未来启动屏障。
// 返回：实际idle且无未决时成功；取消返回ctx错误而保留owner，已idle但任务或注销未解决返回ErrOrdinaryNodeUnsettled。
func (n *OrdinaryNode) Wait(ctx context.Context) error {
	if n == nil || n.state == nil {
		return ErrOrdinaryNode
	}
	if ctx == nil {
		return ErrLayoutContext
	}
	s := n.state
	s.mu.Lock()
	idle := s.idle
	s.mu.Unlock()
	select {
	case <-idle:
		status, _ := n.Snapshot()
		if status.Unsettled {
			return ErrOrdinaryNodeUnsettled
		}
		s.recoverOrdinaryNode(4)
		return nil
	case <-ctx.Done():
		s.observeOrdinaryNode(ctx.Err(), false)
		return ctx.Err()
	}
}

// String 业务作用：默认格式化隔离节点身份、Handler和持久坐标。
// 参数说明: 无。
// 返回：固定节点类别，不读取Redis或取得业务权威。
func (n OrdinaryNode) String() string {
	return "job.OrdinaryNode"
}

// GoString 业务作用：详细格式化仍不展开节点私有装配。
// 参数说明: 无。
// 返回：固定类别摘要，状态须显式调用Snapshot。
func (n OrdinaryNode) GoString() string {
	return n.String()
}

// LogValue 业务作用：结构日志保持原声明、函数及身份私有。
// 参数说明: 无。
// 返回：固定字符串属性，不触发任何节点操作。
func (n OrdinaryNode) LogValue() slog.Value {
	return slog.StringValue(n.String())
}
