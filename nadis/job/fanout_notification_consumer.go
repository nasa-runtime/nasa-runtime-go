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
	ErrFanoutNotificationConsumer     = errors.New("nadis/job: fanout notification consumer rejected")
	ErrFanoutNotificationAdmission    = errors.New("nadis/job: fanout notification admission closed")
	ErrFanoutNotificationCapacity     = errors.New("nadis/job: fanout notification capacity exhausted")
	ErrFanoutNotificationDuplicate    = errors.New("nadis/job: physical fanout notification already supervised")
	ErrFanoutNotificationVerification = errors.New("nadis/job: fanout notification verification unavailable")
	ErrFanoutNotificationUnsettled    = errors.New("nadis/job: fanout notification requires reconciliation")
)

type FanoutNotificationConsumer struct {
	state *fanoutNotificationConsumerState
}

type FanoutNotificationConsumerStatus struct {
	Accepting      bool
	Capacity       int
	WorkerCapacity int
	Active         int
	Resolving      int
	ControlActive  int
	Unsettled      int
}

type FanoutNotificationPendingDescription struct {
	FanoutID            string
	RootRunID           string
	SnapshotID          string
	WorkerName          string
	Seq                 int64
	AssignmentEpoch     int64
	MessageID           string
	Stage               string
	RequestIntentDigest string
	Attempt             int32
	AttemptToken        int64
}

type FanoutNotificationResultDescription struct {
	Code             string
	Accepted         bool
	Observed         bool
	HandlerInvoked   bool
	NextVisibleAt    int64
	RetryAfterMillis int64
}

type FanoutNotificationResult struct {
	description FanoutNotificationResultDescription
	accept      *FanoutAcceptResult
	capacity    *FanoutCapacityDeferResult
	execution   FanoutHandlerExecutionResult
	deadline    time.Time
}

type fanoutNotificationConsumerState struct {
	mu             sync.Mutex
	catalog        *fanoutHandlerCatalogState
	executor       *fanoutHandlerExecutorState
	capacity       int
	workerCapacity int
	workers        []int
	active         int
	resolving      int
	controlActive  int
	stopped        bool
	signalLoop     *fanoutSignalLoopState
	runs           map[fanoutHandlerRunKey]*fanoutNotificationCall
	pending        map[fanoutHandlerRunKey]FanoutNotificationPendingDescription
	idle           chan struct{}
	events         [8]nalog.EventGate
}

type fanoutNotificationCall struct {
	consumer       *fanoutNotificationConsumerState
	notification   *fanoutNotificationState
	worker         int
	key            fanoutHandlerRunKey
	nodeDeadline   time.Time
	fromSignalLoop bool
	description    FanoutNotificationPendingDescription
	capacityKey    fanoutCapacityDeferPendingKey
	hasCapacityKey bool
	acceptSent     bool
	capacitySent   bool
	probeHeld      bool
	returned       bool
}

// NewNotificationConsumer 业务作用：为定向通知建立独立有界处理域，将接收和容量背压交接给同一受管执行器。
// 参数说明: 无。
// 返回：共享原Registry的同步处理器，内部自动续租执行器尚未启动业务；空catalog或容量越界拒绝。不订阅、登记、启动心跳或关闭借用客户端。
func (c *FanoutHandlerCatalog) NewNotificationConsumer() (*FanoutNotificationConsumer, error) {
	executor, err := c.NewRenewingHandlerExecutor()
	if err != nil {
		return nil, err
	}
	return newFanoutNotificationConsumer(executor.state), nil
}

// newFanoutNotificationConsumer 业务作用：从原自动续租执行器建立通知许可与物理处理责任，不另造业务预算。
// 参数说明：
// - executor：与原catalog和Registry一致的私有自动续租执行器，构造不改动其动态状态。
// 返回：尚未读取或运行的独立通知owner；不取得动态锁、调用外部代码或创建后台任务。
func newFanoutNotificationConsumer(executor *fanoutHandlerExecutorState) *FanoutNotificationConsumer {
	cfg := executor.catalog.profile.description.Config
	capacity := min(int64(MaxHandlerExecutorCapacity), max(int64(16), int64(cfg.ExecutorCapacity)*4))
	workerCapacity := min(capacity, max(int64(16), int64(cfg.HandlerCapacity)*4))
	idle := make(chan struct{})
	close(idle)
	return &FanoutNotificationConsumer{
		state: &fanoutNotificationConsumerState{
			catalog:        executor.catalog,
			executor:       executor,
			capacity:       int(capacity),
			workerCapacity: int(workerCapacity),
			workers:        make([]int, len(executor.catalog.ordered)),
			runs:           make(map[fanoutHandlerRunKey]*fanoutNotificationCall),
			pending:        make(map[fanoutHandlerRunKey]FanoutNotificationPendingDescription),
			idle:           idle,
		},
	}
}

// Registry 业务作用：交付通知处理和内部业务监督共同使用的原登记owner。
// 参数说明: 无。
// 返回：共享状态的独立wrapper；空处理器拒绝，不建立ACTIVE或订阅确认事实。
func (c *FanoutNotificationConsumer) Registry() (*ExecutorRegistry, error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutNotificationConsumer
	}
	return &ExecutorRegistry{
		state: c.state.catalog.registry,
	}, nil
}

// StopAdmission 业务作用：在诊断前关闭新通知、内部业务及可选共同域准入，保留已授权I/O和原业务排干责任。
// 参数说明: 无。
// 返回：本地关闭后nil；空处理器拒绝。停止日志计真实控制，不停止已有业务续租、不注销能力或清除任何未决。
func (c *FanoutNotificationConsumer) StopAdmission() error {
	if c == nil || c.state == nil {
		return ErrFanoutNotificationConsumer
	}
	s := c.state
	s.beginControl()
	defer s.endControl()
	// 共同域必须先于消费者停止日志关闭另一侧新入口，合法旧业务继续承担原责任。
	s.executor.runtime.protectRuntimeHandler(false)
	s.mu.Lock()
	changed := !s.stopped
	// 通知和子执行器一起关门，关闭后已知Received只能交付事实，不能再作为新业务或容量写入授权。
	s.stopped = true
	s.executor.mu.Lock()
	s.executor.stopped = true
	s.executor.mu.Unlock()
	s.mu.Unlock()
	if changed {
		s.logNotification(slog.LevelInfo, "RedisJob fanout notification admission stopped", "stopped", 0, 0)
	}
	return nil
}

// Wait 业务作用：等待全部通知、子业务和控制日志真实退出，再交付独立未决是否已经收口。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的等待预算，宿主先停止新准入才能建立完整停机边界。
// 返回：真实排干且无未决为nil；等待取消为ErrLayoutContext，任何归属本消费域的未决为ErrFanoutNotificationUnsettled，不清账或重放。
func (c *FanoutNotificationConsumer) Wait(ctx context.Context) error {
	if c == nil || c.state == nil {
		return ErrFanoutNotificationConsumer
	}
	if err := layoutCallContext(ctx); err != nil {
		return err
	}
	s := c.state
	s.mu.Lock()
	done := s.idle
	s.mu.Unlock()
	select {
	case <-done:
	case <-ctx.Done():
		return ErrLayoutContext
	}
	pending, err := c.Pending()
	if err != nil {
		return err
	}
	if len(pending) != 0 {
		return ErrFanoutNotificationUnsettled
	}
	return nil
}

// beginControl 业务作用：在有效处理或停止进入诊断前记录本消费及可选共同域的控制责任，使拒绝日志纳入真实排干。
// 参数说明: 无。
// 返回：无；不取得业务或Source许可，必须在全部真实出口配对endControl。
func (s *fanoutNotificationConsumerState) beginControl() {
	s.executor.runtime.beginRuntimeControl()
	s.mu.Lock()
	if s.controlActive == 0 {
		s.idle = make(chan struct{})
	}
	s.controlActive++
	s.mu.Unlock()
}

// endControl 业务作用：在控制、异常展开及其诊断真正结束后交付本消费及可选共同域的排干，不提前释放同步调用责任。
// 参数说明: 无。
// 返回：无；最后真实控制关闭当前等待通道，不清除持久未决。
func (s *fanoutNotificationConsumerState) endControl() {
	s.mu.Lock()
	s.controlActive--
	if s.controlActive == 0 {
		close(s.idle)
	}
	s.mu.Unlock()
	s.executor.runtime.endRuntimeControl()
}

// String 业务作用：默认格式化不展开通知、节点及处理中的业务坐标。
// 参数说明: 无。
// 返回：固定处理器类别，不访问持久状态。
func (c FanoutNotificationConsumer) String() string {
	return "job.FanoutNotificationConsumer"
}

// GoString 业务作用：详细格式化继续保持通知和业务责任私有。
// 参数说明: 无。
// 返回：固定处理器类别。
func (c FanoutNotificationConsumer) GoString() string {
	return c.String()
}

// LogValue 业务作用：结构日志不自动记录通知、Worker、消息或未决身份。
// 参数说明: 无。
// 返回：固定字符串属性，不改变消费准入。
func (c FanoutNotificationConsumer) LogValue() slog.Value {
	return slog.StringValue(c.String())
}
