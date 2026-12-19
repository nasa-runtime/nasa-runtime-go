package job

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"nasa/nalog"
)

var (
	ErrFanoutHandlerExecutor   = errors.New("nadis/job: fanout handler executor rejected")
	ErrFanoutHandlerAdmission  = errors.New("nadis/job: fanout handler admission closed")
	ErrFanoutHandlerCapacity   = errors.New("nadis/job: fanout handler capacity exhausted")
	ErrFanoutHandlerDuplicate  = errors.New("nadis/job: physical fanout shard already supervised")
	ErrFanoutHandlerAuthority  = errors.New("nadis/job: fanout handler authority unavailable")
	ErrFanoutHandlerTimeout    = errors.New("nadis/job: fanout handler execution timeout")
	ErrFanoutHandlerInvocation = errors.New("nadis/job: fanout handler invocation failed")
	ErrFanoutHandlerUnsettled  = errors.New("nadis/job: fanout handler requires reconciliation")
	ErrFanoutHandlerRenewal    = errors.New("nadis/job: managed fanout renewal unavailable")
	errFanoutHandlerReturned   = errors.New("nadis/job: fanout handler returned")
)

type FanoutHandlerExecutor struct {
	state *fanoutHandlerExecutorState
}

type FanoutHandlerExecutorStatus struct {
	AutomaticRenewal bool
	Accepting        bool
	Capacity         int
	WorkerCapacity   int
	Active           int
	ControlActive    int
	Unsettled        int
}

type FanoutHandlerExecutionResult struct {
	Start   *FanoutStartResult
	Finish  *FanoutFinishResult
	Outcome *Outcome
	Invoked bool
}

type FanoutHandlerPendingDescription struct {
	FanoutID               string
	RootRunID              string
	SnapshotID             string
	WorkerName             string
	Seq                    int64
	AssignmentEpoch        int64
	Attempt                int32
	AttemptToken           int64
	StartIntentDigest      string
	CompletionIntentDigest string
}

type fanoutHandlerRunKey struct {
	fanoutID string
	seq      int64
}

type fanoutHandlerResponsibility struct {
	description FanoutHandlerPendingDescription
	unsettled   bool
}

type fanoutHandlerExecutorState struct {
	mu            sync.Mutex
	catalog       *fanoutHandlerCatalogState
	runtime       *runtimeHandlerExecutorState
	stopped       bool
	renewing      bool
	active        int
	controlActive int
	unsettled     int
	workers       []int
	runs          map[fanoutHandlerRunKey]fanoutHandlerResponsibility
	idle          chan struct{}
	events        [12]nalog.EventGate
}

type fanoutHandlerCall struct {
	executor       *fanoutHandlerExecutorState
	request        *fanoutStartRequestState
	parent         context.Context
	worker         int
	key            fanoutHandlerRunKey
	owner          *FanoutAttempt
	nodeDeadline   time.Time
	leaseDeadline  time.Time
	claimed        bool
	granted        atomic.Bool
	returned       bool
	unsettled      atomic.Bool
	failed         atomic.Bool
	cancel         context.CancelCauseFunc
	deadlines      []context.CancelFunc
	guard          *fanoutHandlerExecutionGuard
	dynamic        bool
	renewCancelled atomic.Bool
	supervision    *fanoutLeaseSupervision
	watchDone      chan struct{}
	watchStop      chan struct{}
	watchStopOnce  sync.Once
	startMu        sync.Mutex
	startObserved  time.Time
	startDeadline  time.Time
	fromSignalLoop bool
	startWrite     *fanoutWriteAttempt
	startRPCStop   context.CancelFunc
	startStop      chan struct{}
	startDone      chan struct{}
	startStopOnce  sync.Once
}

// NewHandlerExecutor 业务作用：为冻结Fanout绑定建立独立执行域，在领取前保留总容量、Worker容量与物理分片唯一责任。
// 参数说明: 无。
// 返回：尚无后台工作的独立执行域；空catalog或容量超出MaxHandlerExecutorCapacity拒绝。复制句柄共享门禁，分别构造的执行域不提供全局内存去重，宿主管理登记、心跳及注销。
func (c *FanoutHandlerCatalog) NewHandlerExecutor() (*FanoutHandlerExecutor, error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutHandlerCatalog
	}
	if c.state.profile.description.Config.ExecutorCapacity > MaxHandlerExecutorCapacity {
		return nil, ErrFanoutHandlerExecutor
	}
	idle := make(chan struct{})
	close(idle)
	return &FanoutHandlerExecutor{
		state: &fanoutHandlerExecutorState{
			catalog: c.state,
			workers: make([]int, len(c.state.ordered)),
			runs:    make(map[fanoutHandlerRunKey]fanoutHandlerResponsibility),
			idle:    idle,
		},
	}, nil
}

// NewRenewingHandlerExecutor 业务作用：建立沿原已确认节点与attempt窗口周期续租的独立Fanout执行域，保留原容量及物理分片唯一责任。
// 参数说明: 无。
// 返回：尚无后台工作的动态执行域；空catalog及容量越界与NewHandlerExecutor一致拒绝。宿主仍管理登记和心跳，只有实际业务准备完成才启动单次调用的续租监督。
func (c *FanoutHandlerCatalog) NewRenewingHandlerExecutor() (*FanoutHandlerExecutor, error) {
	executor, err := c.NewHandlerExecutor()
	if err != nil {
		return nil, err
	}
	executor.state.renewing = true
	return executor, nil
}

// Execute 业务作用：同步监督原已接收分片的领取、载荷、业务及单次完成，真实退出前持续保留全部本地责任。
// 参数说明：
// - ctx：业务取消及可选总期限，可无deadline；内部Redis调用仍受30秒、原节点和初始租约共同限制。
// - request：本catalog精确原声明冻结的领取请求，不能从公开描述或另一声明重建。
// 返回：已知领取、业务结果和完成事实，错误不抹去完整回执；回调、defer、监督、控制和日志真实退出才退容量，已领取未收口保留有界Pending并关新准入。续租由构造入口决定，不消费通知或管理心跳。
func (e *FanoutHandlerExecutor) Execute(ctx context.Context, request *FanoutStartRequest) (result FanoutHandlerExecutionResult, err error) {
	return e.execute(ctx, request, nil)
}

// execute 业务作用：在共同受管执行链中接受通知接收的初始窗口约束，保持公开显式执行及真实责任语义。
// 参数说明：
// - ctx：业务取消和可选总期限，不附加仅用于接收交接的旧节点截止。
// - request：本catalog精确原声明的领取定位。
// - notification：存在时收紧领取和首次业务交接窗口，并由通知方处理容量背压。显式执行为空。
// 返回：与公开Execute相同的完整事实和固定错误；预期容量拒绝不输出执行器故障事件，仍覆盖真实ControlActive并且不先领取。
func (e *FanoutHandlerExecutor) execute(ctx context.Context, request *FanoutStartRequest, notification *fanoutNotificationCall) (result FanoutHandlerExecutionResult, err error) {
	if e == nil || e.state == nil {
		return result, ErrFanoutHandlerExecutor
	}
	if ctx == nil || ctx.Err() != nil {
		return result, ErrLayoutContext
	}
	s := e.state
	catalog := &FanoutHandlerCatalog{
		state: s.catalog,
	}
	if _, err := catalog.ResolveStartRequest(request); err != nil {
		return result, ErrFanoutStartRequest
	}
	r := request.state
	worker := s.catalog.byWorker[r.accept.description.Notification.Receiver.WorkerName]
	s.beginControl()
	defer s.endControl()
	call, err := s.admit(ctx, r, worker)
	if err != nil {
		if notification == nil || err != ErrFanoutHandlerCapacity {
			s.observeFanoutHandlerFailure(err)
		}
		return result, err
	}
	defer call.end()
	// 接收时的原窗口只可收紧初始交接；业务真正开始后仍由原动态监督采用实际已确认的节点证据。
	if notification != nil {
		if notification.nodeDeadline.Before(call.nodeDeadline) {
			call.nodeDeadline = notification.nodeDeadline
		} else if notification.fromSignalLoop {
			// 领取预约收紧的节点截止沿同一提示交回 Worker，下一次观察不能借后续心跳恢复旧窗口。
			notification.consumer.mu.Lock()
			notification.nodeDeadline = call.nodeDeadline
			notification.consumer.mu.Unlock()
		}
		call.fromSignalLoop = notification.fromSignalLoop
	}
	s.recoverFanoutHandlerAdmission()
	result, err = call.execute(ctx)
	call.returned = true
	return result, err
}

// admit 业务作用：以当前私有Worker登记和局部及可选共同容量原子预约物理分片，不能先取得Redis执行权再等待业务槽。
// 参数说明：
// - ctx：已验证存活的业务上下文，仅保留其原父节点责任。
// - request：精确原绑定的不可变领取请求。
// - worker：冻结有序绑定中的精确索引。
// 返回：持有完整容量和FID/seq责任的唯一调用；节点、停止、重复或容量拒绝不访问Redis，不输出锁内日志。
func (s *fanoutHandlerExecutorState) admit(ctx context.Context, request *fanoutStartRequestState, worker int) (*fanoutHandlerCall, error) {
	declaration := s.catalog.ordered[worker].declaration
	registry := s.catalog.registry
	registry.mu.Lock()
	now := time.Now()
	_, registered := registry.confirmedWorkers[declaration]
	_, fanout := registry.confirmedFanout[declaration]
	_, retired := registry.retiredCapabilities[declaration]
	valid := registry.checkLivenessLocked(now) == nil && !registry.authorityStarted.IsZero() &&
		!registry.active && !registry.registrationUncertain && registry.pendingHeartbeat == nil &&
		registry.confirmedState == "ACTIVE" && registered && fanout && !retired && registry.fanoutHeartbeatAdmissionLocked()
	remaining := registry.remainingLocked(now)
	registry.mu.Unlock()
	// 远端存在相同节点不能替代本catalog完整确认，证据不足时不取得业务或持久责任。
	if !valid || remaining <= 0 {
		return nil, ErrFanoutHandlerAuthority
	}
	n := request.accept.description.Notification
	key := fanoutHandlerRunKey{
		fanoutID: n.FanoutID,
		seq:      n.Seq,
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped || s.catalogClosed() {
		return nil, ErrFanoutHandlerAdmission
	}
	if _, exists := s.runs[key]; exists {
		return nil, ErrFanoutHandlerDuplicate
	}
	config := s.catalog.profile.description.Config
	// epoch和token变化不能绕过同一物理片责任；容量与唯一key必须一起取得或一起拒绝。
	if s.active >= int(config.ExecutorCapacity) || s.workers[worker] >= int(config.HandlerCapacity) {
		return nil, ErrFanoutHandlerCapacity
	}
	// 两角色共用总量时先取得共同permit，再发布局部key；拒绝不能留下已领取的持久责任。
	if accepted, closed := s.runtime.reserveRuntimeWork(runtimeHandlerFanout); !accepted {
		if closed {
			return nil, ErrFanoutHandlerAdmission
		}
		return nil, ErrFanoutHandlerCapacity
	}
	s.runs[key] = fanoutHandlerResponsibility{
		description: FanoutHandlerPendingDescription{
			FanoutID:          n.FanoutID,
			RootRunID:         request.accept.description.RootRunID,
			SnapshotID:        request.accept.description.SnapshotID,
			WorkerName:        n.Receiver.WorkerName,
			Seq:               n.Seq,
			AssignmentEpoch:   n.AssignmentEpoch,
			StartIntentDigest: request.description.IntentDigest,
		},
	}
	s.active++
	s.workers[worker]++
	return &fanoutHandlerCall{
		executor:     s,
		request:      request,
		parent:       ctx,
		worker:       worker,
		key:          key,
		nodeDeadline: now.Add(remaining),
	}, nil
}

// beginControl 业务作用：在有效控制进入诊断或业务前记录真实调用，拒绝日志阻塞也不能被Wait误认已经退出。
// 参数说明: 无。
// 返回：无；不借用业务容量或Source，调用方必须在全部实际defer及日志退出后配对endControl。
func (s *fanoutHandlerExecutorState) beginControl() {
	s.runtime.beginRuntimeControl()
	s.mu.Lock()
	if s.controlActive == 0 {
		s.idle = make(chan struct{})
	}
	s.controlActive++
	s.mu.Unlock()
}

// endControl 业务作用：以控制真实返回作为排干证据，业务、监督或日志未结束时不提前发布idle。
// 参数说明: 无。
// 返回：无；最后有效Execute或StopAdmission退出才通知等待者，不清除Pending。
func (s *fanoutHandlerExecutorState) endControl() {
	s.mu.Lock()
	s.controlActive--
	if s.controlActive == 0 {
		close(s.idle)
	}
	s.mu.Unlock()
	s.runtime.endRuntimeControl()
}

// catalogClosed 业务作用：合取原接收、领取及可选共同执行域保护，Raw Unknown诊断尚未结束也不能开放受管新业务。
// 参数说明: 无。
// 返回：原catalog或共同执行域已停止为真；Raw保护释放共同锁后才调用执行域hook，锁次序不跨日志或I/O。
func (s *fanoutHandlerExecutorState) catalogClosed() bool {
	if s.runtime != nil && s.runtime.admission.closed() {
		return true
	}
	control := &s.catalog.accept
	control.mu.Lock()
	stopped := control.stopped
	control.mu.Unlock()
	return stopped
}

// StopAdmission 业务作用：永久停止本执行域新工作，装配共同域时同时关闭其两角色入口，已有回调及控制保留真实收口责任。
// 参数说明: 无。
// 返回：门禁先关闭再INFO，控制责任持续到输出真实结束；空句柄拒绝，不注销节点或取消在跑业务。
func (e *FanoutHandlerExecutor) StopAdmission() error {
	if e == nil || e.state == nil {
		return ErrFanoutHandlerExecutor
	}
	s := e.state
	s.beginControl()
	defer s.endControl()
	// 共同门禁先于本角色停止日志，避免另一个角色在输出期间继续取得新许可。
	s.runtime.protectRuntimeHandler(false)
	s.mu.Lock()
	changed := !s.stopped
	// 正常停机只撤销新准入，不能借日志或停止请求提前释放已有物理分片和容量。
	s.stopped = true
	s.mu.Unlock()
	if changed {
		s.logFanoutHandlerEvent(slog.LevelInfo, "RedisJob fanout handler admission stopped", "stopped", 0, 0)
	}
	return nil
}

// Status 业务作用：区分业务容量、有效控制真实在途及待核对账，取消不能制造已经排干的快照。
// 参数说明: 无。
// 返回：独立标量；AutomaticRenewal仅指示构造模式，Active为已受理业务，ControlActive包含有效Execute及StopAdmission的拒绝和确认日志，观察方法不新占业务槽。Accepting仅为共同门禁，不替代当前登记或容量裁决。
func (e *FanoutHandlerExecutor) Status() (FanoutHandlerExecutorStatus, error) {
	if e == nil || e.state == nil {
		return FanoutHandlerExecutorStatus{}, ErrFanoutHandlerExecutor
	}
	s := e.state
	s.mu.Lock()
	defer s.mu.Unlock()
	config := s.catalog.profile.description.Config
	return FanoutHandlerExecutorStatus{
		AutomaticRenewal: s.renewing,
		Accepting:        !s.stopped && !s.catalogClosed(),
		Capacity:         int(config.ExecutorCapacity),
		WorkerCapacity:   int(config.HandlerCapacity),
		Active:           s.active,
		ControlActive:    s.controlActive,
		Unsettled:        s.unsettled,
	}, nil
}

// Pending 业务作用：显式交付已领取未收口的原物理身份，成功或注销不能清除另一份责任。
// 参数说明: 无。
// 返回：按FID/seq排序的有界独立值切片，包含原请求意图和已知token，不含正文、函数或执行上下文；空句柄拒绝。
func (e *FanoutHandlerExecutor) Pending() ([]FanoutHandlerPendingDescription, error) {
	if e == nil || e.state == nil {
		return nil, ErrFanoutHandlerExecutor
	}
	s := e.state
	s.mu.Lock()
	values := make([]FanoutHandlerPendingDescription, 0, s.unsettled)
	for _, value := range s.runs {
		if value.unsettled {
			values = append(values, value.description)
		}
	}
	s.mu.Unlock()
	sort.Slice(values, func(i, j int) bool {
		if values[i].FanoutID != values[j].FanoutID {
			return values[i].FanoutID < values[j].FanoutID
		}
		return values[i].Seq < values[j].Seq
	})
	return values, nil
}

// Wait 业务作用：等待有效Execute及停止控制的全部真实退出，旧Pending仍独立阻止声称完成排干。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的观察预算，宿主先StopAdmission建立完整停机边界。
// 返回：当前有效控制全部结束且无Pending时nil；预算失败为ErrLayoutContext，未收口为ErrFanoutHandlerUnsettled，等待取消不释放在跑容量或清账。
func (e *FanoutHandlerExecutor) Wait(ctx context.Context) error {
	if e == nil || e.state == nil {
		return ErrFanoutHandlerExecutor
	}
	if err := layoutCallContext(ctx); err != nil {
		return err
	}
	s := e.state
	s.mu.Lock()
	done := s.idle
	s.mu.Unlock()
	select {
	case <-done:
	case <-ctx.Done():
		s.observeFanoutHandlerFailure(ErrLayoutContext)
		return ErrLayoutContext
	}
	s.recoverFanoutHandlerEvent(7)
	s.mu.Lock()
	unsettled := s.unsettled
	s.mu.Unlock()
	if unsettled != 0 {
		return ErrFanoutHandlerUnsettled
	}
	return nil
}

// String 业务作用：默认格式化不展开本地执行计划、物理身份或待核对材料。
// 参数说明: 无。
// 返回：固定受管执行域类别。
func (e FanoutHandlerExecutor) String() string {
	return "job.FanoutHandlerExecutor"
}

// GoString 业务作用：详细格式化仍保持受管责任和原函数绑定私有。
// 参数说明: 无。
// 返回：固定类别摘要。
func (e FanoutHandlerExecutor) GoString() string {
	return e.String()
}

// LogValue 业务作用：结构日志不隐式读取原业务计划或未决身份。
// 参数说明: 无。
// 返回：固定字符串属性。
func (e FanoutHandlerExecutor) LogValue() slog.Value {
	return slog.StringValue(e.String())
}
