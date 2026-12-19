package job

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"nasa/nalog"
)

const MaxHandlerExecutorCapacity = 65536

var (
	ErrHandlerExecutor   = errors.New("nadis/job: handler executor rejected")
	ErrHandlerAdmission  = errors.New("nadis/job: handler execution admission closed")
	ErrHandlerCapacity   = errors.New("nadis/job: handler execution capacity exhausted")
	ErrHandlerDuplicate  = errors.New("nadis/job: physical run already supervised")
	ErrHandlerAuthority  = errors.New("nadis/job: handler execution authority unavailable")
	ErrHandlerTimeout    = errors.New("nadis/job: handler execution timeout")
	ErrHandlerInvocation = errors.New("nadis/job: handler invocation failed")
	ErrHandlerUnsettled  = errors.New("nadis/job: handler persistence requires reconciliation")
	errHandlerReturned   = errors.New("nadis/job: handler invocation returned")
)

type HandlerExecutor struct {
	state *handlerExecutorState
}

type HandlerExecutorStatus struct {
	Accepting        bool
	Capacity         int
	WorkerCapacity   int
	Active           int
	Unsettled        int
	AutomaticRenewal bool
}

type HandlerExecutionResult struct {
	Start               *RunStartResult
	Finish              *RunFinishResult
	Outcome             *Outcome
	Invoked             bool
	FanoutPrepare       *FanoutRootPrepareResult
	TransferredToFanout bool
}

type handlerRunKey struct {
	shard uint32
	runID string
}

type handlerExecutorState struct {
	maintenance *maintenanceLoopState
	admission   *ordinaryAdmission
	runtime     *runtimeHandlerExecutorState
	mu          sync.Mutex
	catalog     *handlerCatalogState
	renewing    bool
	stopped     bool
	active      int
	unsettled   int
	workers     []int
	runs        map[handlerRunKey]bool
	idle        chan struct{}
	events      [10]nalog.EventGate
}

type handlerCall struct {
	executor      *handlerExecutorState
	request       *runStartRequestState
	worker        int
	key           handlerRunKey
	owner         *RunAttempt
	nodeDeadline  time.Time
	leaseDeadline time.Time
	claimed       bool
	unsettled     bool
	returned      bool
	cancel        context.CancelCauseFunc
	deadlines     []context.CancelFunc
	watchStop     func() bool
	watchDone     chan struct{}
	supervision   *handlerLeaseSupervision
	guard         *handlerExecutionGuard
}

// NewHandlerExecutor 业务作用：为冻结普通绑定建立独立有界执行域，在领取之前保留总容量、Worker容量及物理Run唯一责任。
// 参数说明: 无。
// 返回：未启动后台循环的执行器；空catalog或运行容量超过MaxHandlerExecutorCapacity拒绝。不登记能力、启动心跳或续租，借用的来源与注册表仍由宿主关闭。
func (c *HandlerCatalog) NewHandlerExecutor() (*HandlerExecutor, error) {
	if c == nil || c.state == nil {
		return nil, ErrHandlerCatalog
	}
	config := c.state.profile.description.Config
	if config.ExecutorCapacity > MaxHandlerExecutorCapacity {
		return nil, ErrHandlerExecutor
	}
	idle := make(chan struct{})
	close(idle)
	return &HandlerExecutor{state: &handlerExecutorState{
		catalog: c.state,
		workers: make([]int, len(c.state.ordered)),
		runs:    make(map[handlerRunKey]bool),
		idle:    idle,
	}}, nil
}

// NewRenewingHandlerExecutor 业务作用：显式建立自动续租的普通执行域，动态观察原节点及attempt窗口并保留所有真实续租责任。
// 参数说明: 无。
// 返回：与初始窗口执行器相同的容量及唯一责任门禁；调用期间自动串行续租，异常或迟到证据不能重新开放旧owner。不启动节点心跳、消费循环或恢复调度，构造不访问Redis。
func (c *HandlerCatalog) NewRenewingHandlerExecutor() (*HandlerExecutor, error) {
	executor, err := c.NewHandlerExecutor()
	if err != nil {
		return nil, err
	}
	executor.state.renewing = true
	return executor, nil
}

// Execute 业务作用：同步接管一次普通领取、载荷核对、业务调用和持久完成，所有真实退出之前持续保留本地责任。
// 参数说明：
// - ctx：业务协作取消及可选总期限；允许没有deadline，单次Redis调用另受30秒及原权威窗口约束。
// - request：本catalog原绑定声明产生的领取请求，相同公开描述不能改绑函数。
// 返回：已知领取、业务结果及完成事实；Fanout移交单独交付准备事实，Outcome与Finish为空，错误不抹去已有回执。普通构造保持初始窗口，自动续租只采用原完整证据；回调、defer和已受理控制调用真实返回后才归还容量。未知关闭新准入并保留待核对身份，不自动重试。
func (e *HandlerExecutor) Execute(ctx context.Context, request *RunStartRequest) (result HandlerExecutionResult, err error) {
	if e == nil || e.state == nil {
		return result, ErrHandlerExecutor
	}
	s := e.state
	s.runtime.beginRuntimeControl()
	defer s.runtime.endRuntimeControl()
	call, err := s.admit(ctx, request)
	if err != nil {
		s.observeHandlerRejection(err)
		return result, err
	}
	defer call.end()
	s.recoverHandlerAdmission()
	result, err = call.execute(ctx)
	call.returned = true
	return result, err
}

// admit 业务作用：在任何Redis调用或日志之前原子取得局部及可选共同容量与Run责任，拒绝未确认节点和歧义绑定。
// 参数说明：
// - ctx：尚未取消的原业务上下文。
// - request：待核对的原私有领取请求。
// 返回：唯一调用责任；拒绝时不占用容量、不访问Redis。调用期间不持本地锁输出日志。
func (s *handlerExecutorState) admit(ctx context.Context, request *RunStartRequest) (*handlerCall, error) {
	if ctx == nil || ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	if request == nil || request.state == nil {
		return nil, ErrRunStartRequest
	}
	r := request.state
	// 函数必须来自同一冻结声明，不能用可复制的任务描述替换本地业务实现。
	index, exists := s.catalog.byJob[r.description.JobName]
	if !exists || r.declaration != s.catalog.ordered[index].declaration || r.config != s.catalog.profile.description.Config {
		return nil, ErrRunStartRequest
	}
	registry := s.catalog.registry
	registry.mu.Lock()
	now := time.Now()
	// 完整ACTIVE登记和原Worker确认缺一不可，单纯存在节点预算不能证明该绑定已发布。
	_, registered := registry.confirmedWorkers[r.declaration]
	valid := registry.checkLivenessLocked(now) == nil && !registry.authorityStarted.IsZero() && !registry.registrationUncertain && registry.pendingHeartbeat == nil && registered && registry.confirmedState == "ACTIVE"
	remaining := registry.remainingLocked(now)
	registry.mu.Unlock()
	if !valid || remaining <= 0 {
		return nil, ErrHandlerAuthority
	}
	key := handlerRunKey{
		shard: r.description.Shard,
		runID: r.description.RunID,
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped || s.admission.closed() {
		return nil, ErrHandlerAdmission
	}
	if _, exists := s.runs[key]; exists {
		return nil, ErrHandlerDuplicate
	}
	config := s.catalog.profile.description.Config
	// 容量与物理Run责任一起取得，任何一个不足都不能先领取再等待本地执行槽。
	if s.active >= int(config.ExecutorCapacity) || s.workers[index] >= int(config.HandlerCapacity) {
		return nil, ErrHandlerCapacity
	}
	// 共同总量必须在局部责任发布之前取得；不足或关闭时不发送领取，也不留下半份容量。
	if accepted, closed := s.runtime.reserveRuntimeWork(runtimeHandlerOrdinary); !accepted {
		if closed {
			return nil, ErrHandlerAdmission
		}
		return nil, ErrHandlerCapacity
	}
	if s.active == 0 {
		s.idle = make(chan struct{})
	}
	s.active++
	s.workers[index]++
	s.runs[key] = false
	return &handlerCall{
		executor:     s,
		request:      r,
		worker:       index,
		key:          key,
		nodeDeadline: now.Add(remaining),
	}, nil
}

// StopAdmission 业务作用：永久停止新的普通领取，装配共同域时同时关闭其两角色入口，已有业务及持久调用保留真实退出责任。
// 参数说明: 无。
// 返回：本地入口关闭后nil；空句柄拒绝。不取消正在运行的Handler，不注销节点或关闭借用客户端。
func (e *HandlerExecutor) StopAdmission() error {
	if e == nil || e.state == nil {
		return ErrHandlerExecutor
	}
	s := e.state
	s.runtime.beginRuntimeControl()
	defer s.runtime.endRuntimeControl()
	s.mu.Lock()
	changed := !s.stopped
	// 准入撤销必须先于输出，阻塞日志不能让后续领取越过停机边界。
	s.admission.close()
	s.stopped = true
	s.mu.Unlock()
	if changed {
		s.logHandlerEvent(slog.LevelInfo, "RedisJob handler admission stopped", "stopped", 0, 0)
	}
	return nil
}

// Status 业务作用：交付执行域容量、真实在途与待核对数量，不从取消或持久回执推断业务已退出。
// 参数说明: 无。
// 返回：独立标量快照；空句柄拒绝，待核对身份只占有界集合且保持入口关闭。
func (e *HandlerExecutor) Status() (HandlerExecutorStatus, error) {
	if e == nil || e.state == nil {
		return HandlerExecutorStatus{}, ErrHandlerExecutor
	}
	s := e.state
	s.mu.Lock()
	defer s.mu.Unlock()
	config := s.catalog.profile.description.Config
	return HandlerExecutorStatus{
		Accepting:        !s.stopped && !s.admission.closed(),
		Capacity:         int(config.ExecutorCapacity),
		WorkerCapacity:   int(config.HandlerCapacity),
		Active:           s.active,
		Unsettled:        s.unsettled,
		AutomaticRenewal: s.renewing,
	}, nil
}

// Wait 业务作用：观察已受理调用的真实排干，包含Handler/defer、Redis及最终日志，等待超时不归还责任。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的等待预算；宿主先StopAdmission才能建立完整停机边界。
// 返回：当时全部受理调用退出且无待核对持久责任为nil；未收口持久事实返回ErrHandlerUnsettled，等待预算失败返回ErrLayoutContext。本方法不停止入口、不执行恢复或注销。
func (e *HandlerExecutor) Wait(ctx context.Context) error {
	if e == nil || e.state == nil {
		return ErrHandlerExecutor
	}
	s := e.state
	if err := layoutCallContext(ctx); err != nil {
		s.observeHandlerRejection(ErrLayoutContext)
		return err
	}
	s.mu.Lock()
	done := s.idle
	s.mu.Unlock()
	select {
	case <-done:
	case <-ctx.Done():
		s.observeHandlerFailure(8)
		return ErrLayoutContext
	}
	s.recoverHandlerEvent(8)
	s.mu.Lock()
	unsettled := s.unsettled
	s.mu.Unlock()
	if unsettled != 0 {
		return ErrHandlerUnsettled
	}
	return nil
}

// String 业务作用：默认格式化不展开执行器绑定和待核对Run材料。
// 参数说明: 无。
// 返回：固定执行器类别摘要。
func (e HandlerExecutor) String() string {
	return "job.HandlerExecutor"
}

// GoString 业务作用：详细格式化仍保持执行资源私有。
// 参数说明: 无。
// 返回：固定类别摘要。
func (e HandlerExecutor) GoString() string {
	return e.String()
}

// LogValue 业务作用：结构日志不自动展开执行域材料。
// 参数说明: 无。
// 返回：固定字符串属性，不读取Run或业务结果。
func (e HandlerExecutor) LogValue() slog.Value {
	return slog.StringValue(e.String())
}
