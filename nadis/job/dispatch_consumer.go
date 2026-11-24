package job

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"nasa/nalog"
)

var (
	ErrDispatchConsumer = errors.New("nadis/job: dispatch consumer rejected")
	ErrDispatchRecord   = errors.New("nadis/job: dispatch message refused")
	ErrDispatchStorage  = errors.New("nadis/job: dispatch stream storage refused")
	ErrDispatchRead     = errors.New("nadis/job: dispatch layout read unavailable")
	ErrDispatchUnknown  = errors.New("nadis/job: dispatch delivery outcome unknown")
	ErrDispatchBusy     = errors.New("nadis/job: dispatch worker read still active")
)

type DispatchConsumer struct {
	state *dispatchConsumerState
}

type DispatchConsumerStatus struct {
	Accepting      bool
	Capacity       int
	WorkerCapacity int
	Active         int
	Unsettled      int
}

type DispatchResultDescription struct {
	Received       bool
	Reclaimed      bool
	Shard          uint32
	JobName        string
	WorkerName     string
	RunID          string
	MessageID      string
	DeletedPending int
	HandlerInvoked bool
}

type DispatchResult struct {
	valid       bool
	description DispatchResultDescription
	execution   HandlerExecutionResult
	deferral    *RunDeferResult
}

type dispatchBinding struct {
	shard  uint32
	stream string
	worker string
}

type dispatchConsumerState struct {
	admission *ordinaryAdmission
	mu        sync.Mutex
	catalog   *handlerCatalogState
	executor  *handlerExecutorState
	bindings  []dispatchBinding
	cursors   []string
	workers   []int
	readers   []bool
	runs      map[handlerRunKey]bool
	stopped   bool
	active    int
	unsettled int
	idle      chan struct{}
	events    [8]nalog.EventGate
	loop      *dispatchLoopState
}

type dispatchPoll struct {
	consumer       *dispatchConsumerState
	loop           *dispatchLoopState
	worker         int
	nodeDeadline   time.Time
	cursor         string
	readMayExist   bool
	readKnown      bool
	readerReleased bool
	returned       bool
	unsettled      bool
	retainRun      bool
	hasRun         bool
	runKey         handlerRunKey
	result         *DispatchResult
}

// NewDispatchConsumer 业务作用：为冻结普通Handler计划建立有界消息消费owner，容量覆盖真实读取、业务执行、延后与最终日志。
// 参数说明: 无。
// 返回：尚未读取或启动后台循环的独立消费器，内部使用自动续租执行器并共享原Registry；非法catalog或容量拒绝。不登记节点、启动心跳或接管借用客户端关闭。
func (c *HandlerCatalog) NewDispatchConsumer() (*DispatchConsumer, error) {
	inner, err := c.NewRenewingHandlerExecutor()
	if err != nil {
		return nil, err
	}
	return newDispatchConsumer(inner.state)
}

// newDispatchConsumer 业务作用：从已冻结的自动续租执行器建立独立消息游标与读取责任，不重建其业务容量。
// 参数说明：
// - executor：与原catalog和Registry一致、尚未装配本消费者的私有执行器。
// 返回：纯内存消费owner及固定路由；布局不成立拒绝，不取得动态锁、访问Redis或修改原执行器。
func newDispatchConsumer(executor *handlerExecutorState) (*DispatchConsumer, error) {
	catalog := executor.catalog
	s := &dispatchConsumerState{
		catalog:  catalog,
		executor: executor,
		bindings: make([]dispatchBinding, len(catalog.ordered)),
		cursors:  make([]string, len(catalog.ordered)),
		workers:  make([]int, len(catalog.ordered)),
		readers:  make([]bool, len(catalog.ordered)),
		runs:     make(map[handlerRunKey]bool),
		idle:     make(chan struct{}),
	}
	keyspace := &Keyspace{state: catalog.profile.layout.keyspace}
	for index, binding := range catalog.ordered {
		definition := binding.declaration.definition.description
		shard, err := keyspace.ScheduleShard(definition.Name)
		if err != nil {
			return nil, ErrDispatchConsumer
		}
		stream, err := keyspace.Dispatch(shard, definition.WorkerName)
		if err != nil {
			return nil, ErrDispatchConsumer
		}
		s.bindings[index] = dispatchBinding{
			shard:  shard,
			stream: stream,
			worker: definition.WorkerName,
		}
		s.cursors[index] = "0-0"
	}
	close(s.idle)
	return &DispatchConsumer{state: s}, nil
}

// Registry 业务作用：交付同一冻结消费计划的共享节点登记owner，使消息读取与已安装Handler使用同一身份及确认窗口。
// 参数说明: 无。
// 返回：共享原注册状态的独立wrapper；空句柄拒绝。不登记能力、启动心跳或证明消费已经运行。
func (c *DispatchConsumer) Registry() (*ExecutorRegistry, error) {
	if c == nil || c.state == nil {
		return nil, ErrDispatchConsumer
	}
	return &ExecutorRegistry{state: c.state.catalog.registry}, nil
}

// ConsumeOnce 业务作用：在原Worker Stream先接管闲置PEL再读取至多一条新消息，同步保留到业务完成或受控延后真实退出。
// 参数说明：
// - ctx：业务协作取消及可选总期限，单次命令另受30秒及原节点窗口约束。
// - jobName：本catalog精确任务名，用于选择已登记的原Worker Stream，不裁剪或回退。
// 返回：完整已知读取、执行或延后事实；为空时Received为假。未知读取、损坏消息或未收口持久责任关闭新准入，不自动重试；取消或等待超时不释放真实在途。不启动轮询循环或节点心跳。
func (c *DispatchConsumer) ConsumeOnce(ctx context.Context, jobName string) (result *DispatchResult, err error) {
	return c.consumeOnce(ctx, jobName, nil)
}

// consumeOnce 业务作用：为单条原消息保留完整消费责任，并将循环的可选读前保护绑定到本次实际读取。
// 参数说明：
// - ctx：原业务协作上下文，不安装可泄露给Handler的监督标记。
// - jobName：冻结计划内的精确任务名。
// - loop：驱动本次消费的原循环，包含可选心跳与只读退避；为空时使用独立消费合同。
// 返回：原读取、业务或延后事实；暂停在授权读取前拒绝，不虚构PEL或任务未知。
func (c *DispatchConsumer) consumeOnce(ctx context.Context, jobName string, loop *dispatchLoopState) (result *DispatchResult, err error) {
	if c == nil || c.state == nil {
		return nil, ErrDispatchConsumer
	}
	c.state.executor.runtime.beginRuntimeControl()
	defer c.state.executor.runtime.endRuntimeControl()
	poll, err := c.state.reserve(ctx, jobName, loop)
	if err != nil {
		c.state.observeDispatch(err)
		return nil, err
	}
	defer poll.end()
	c.state.recoverDispatch(1)
	c.state.recoverDispatch(2)
	result, err = poll.consume(ctx)
	poll.returned = true
	return result, err
}

// reserve 业务作用：在任何探测、建组或读取之前取得总容量与Worker容量，避免消息已接管却只能等待本地执行槽。
// 参数说明：
// - ctx：尚未取消的宿主上下文。
// - jobName：原冻结绑定的精确任务名。
// - loop：本次轮询的可选控制，监督暂停和退避不得获取新消息责任。
// 返回：唯一有界消费责任；未登记、非ACTIVE、失权、停止或满额在I/O前拒绝。已关闭的本地准入优先于并发排干心跳带来的权威拒绝。
func (s *dispatchConsumerState) reserve(ctx context.Context, jobName string, loop *dispatchLoopState) (*dispatchPoll, error) {
	if ctx == nil || ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	if !canonicalName(jobName) {
		return nil, ErrHandlerNotFound
	}
	index, exists := s.catalog.byJob[jobName]
	if !exists {
		return nil, ErrHandlerNotFound
	}
	if loop != nil && loop.heartbeat != nil {
		if s.dispatchReadClosed() {
			return nil, ErrHandlerAdmission
		}
		// 监督暂停不能通过原节点尚未完成的DRAINING发布窗口取得新的读取许可。
		if err := supervisedDispatchReadAuthority(s.catalog.registry, loop.heartbeat); err != nil {
			if s.dispatchReadClosed() {
				return nil, ErrHandlerAdmission
			}
			return nil, err
		}
	}
	registry := s.catalog.registry
	registry.mu.Lock()
	now := time.Now()
	_, registered := registry.confirmedWorkers[s.catalog.ordered[index].declaration]
	valid := registry.checkLivenessLocked(now) == nil && !registry.authorityStarted.IsZero() && !registry.registrationUncertain && registry.pendingHeartbeat == nil && registry.confirmedState == "ACTIVE" && registered
	remaining := registry.remainingLocked(now)
	registry.mu.Unlock()
	// 只接受完整ACTIVE登记和仍活跃的原节点证据，声明存在不等于当前进程拥有消费资格。
	if !valid || remaining <= 0 {
		// 停机先关本地准入再发布DRAINING，未读消息遇到已关闭的门禁直接排干，避免把正常停机报告为失权。
		if s.dispatchReadClosed() {
			return nil, ErrHandlerAdmission
		}
		return nil, ErrHandlerAuthority
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.executor.mu.Lock()
	closed := s.executor.stopped
	s.executor.mu.Unlock()
	if s.stopped || s.admission.closed() || closed {
		return nil, ErrHandlerAdmission
	}
	config := s.catalog.profile.description.Config
	// 读取也占用最终业务容量，不能用并发拉取绕过Worker或总量限制。
	if s.active >= int(config.ExecutorCapacity) || s.workers[index] >= int(config.HandlerCapacity) {
		return nil, ErrHandlerCapacity
	}
	if s.readers[index] {
		return nil, ErrDispatchBusy
	}
	if s.active == 0 {
		s.idle = make(chan struct{})
	}
	s.active++
	s.workers[index]++
	s.readers[index] = true
	return &dispatchPoll{
		consumer:     s,
		loop:         loop,
		worker:       index,
		nodeDeadline: now.Add(remaining),
		cursor:       s.cursors[index],
	}, nil
}

// dispatchReadClosed 业务作用：为尚未读取的消费请求核对本地门禁，区分已有的停机与Registry拒绝。
// 参数说明: 无。
// 返回：本消费或原执行器已经停止时为true；不取得业务许可、读取消息或把已经发送的I/O解释为未发生。
func (s *dispatchConsumerState) dispatchReadClosed() bool {
	s.mu.Lock()
	s.executor.mu.Lock()
	closed := s.stopped || s.admission.closed() || s.executor.stopped
	s.executor.mu.Unlock()
	s.mu.Unlock()
	return closed
}

// StopAdmission 业务作用：先永久关闭消费、内部执行器及可选共同域的新准入，已有读取及业务保留真实排干与消息处置责任。
// 参数说明: 无。
// 返回：本地关门后nil；空句柄拒绝。不停止已受理Handler的续租，不注销节点或关闭借用客户端。
func (c *DispatchConsumer) StopAdmission() error {
	if c == nil || c.state == nil {
		return ErrDispatchConsumer
	}
	s := c.state
	s.executor.runtime.beginRuntimeControl()
	defer s.executor.runtime.endRuntimeControl()
	// 共同角色先关新门，停止诊断不能使另一侧继续开始业务或新的通知写入。
	s.executor.runtime.protectRuntimeHandler(false)
	s.mu.Lock()
	changed := !s.stopped
	// 两层准入在日志之前同时关门，阻塞输出不能让已经停止的消费器重新调用新业务。
	s.admission.close()
	s.stopped = true
	s.executor.mu.Lock()
	s.executor.stopped = true
	s.executor.mu.Unlock()
	s.mu.Unlock()
	if changed {
		s.logDispatch(slog.LevelInfo, "RedisJob dispatch admission stopped", "stopped", 0, 0)
	}
	return nil
}

// Status 业务作用：交付读取至业务最终日志的真实责任，以及消费侧和执行侧未收口持久数量。
// 参数说明: 无。
// 返回：独立标量快照，Active包含读取及执行且不重复计数；Unsettled不因取消消失。空句柄拒绝，快照不授予持续消费权。
func (c *DispatchConsumer) Status() (DispatchConsumerStatus, error) {
	if c == nil || c.state == nil {
		return DispatchConsumerStatus{}, ErrDispatchConsumer
	}
	s := c.state
	s.mu.Lock()
	defer s.mu.Unlock()
	s.executor.mu.Lock()
	defer s.executor.mu.Unlock()
	config := s.catalog.profile.description.Config
	return DispatchConsumerStatus{
		Accepting:      !s.stopped && !s.executor.stopped && !s.admission.closed(),
		Capacity:       int(config.ExecutorCapacity),
		WorkerCapacity: int(config.HandlerCapacity),
		Active:         s.active,
		Unsettled:      s.unsettled + s.executor.unsettled,
	}, nil
}

// Wait 业务作用：等待所有已受理消费的真实I/O、业务、续租、延后及最终日志排干，保留未知持久责任。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的等待预算，宿主先StopAdmission才能建立完整停机边界。
// 返回：真实排干且无未决持久事实为nil；等待取消为ErrLayoutContext，未收口为ErrHandlerUnsettled。不关闭或注销借用来源。
func (c *DispatchConsumer) Wait(ctx context.Context) error {
	if c == nil || c.state == nil {
		return ErrDispatchConsumer
	}
	if err := layoutCallContext(ctx); err != nil {
		c.state.observeDispatch(err)
		return err
	}
	s := c.state
	s.mu.Lock()
	done := s.idle
	s.mu.Unlock()
	select {
	case <-done:
	case <-ctx.Done():
		s.observeDispatch(ErrLayoutContext)
		return ErrLayoutContext
	}
	status, err := c.Status()
	if err != nil {
		return err
	}
	s.recoverDispatch(7)
	if status.Unsettled != 0 {
		return ErrHandlerUnsettled
	}
	return nil
}

// String 业务作用：默认格式化不展开消费者身份、Stream或未决消息坐标。
// 参数说明: 无。
// 返回：固定消费器类别摘要。
func (c DispatchConsumer) String() string {
	return "job.DispatchConsumer"
}

// GoString 业务作用：详细格式化仍保持消费资源私有。
// 参数说明: 无。
// 返回：固定类别摘要。
func (c DispatchConsumer) GoString() string {
	return c.String()
}

// LogValue 业务作用：结构日志不隐式读取消息、任务或消费者身份。
// 参数说明: 无。
// 返回：固定字符串属性，不触发读取或业务调用。
func (c DispatchConsumer) LogValue() slog.Value {
	return slog.StringValue(c.String())
}
