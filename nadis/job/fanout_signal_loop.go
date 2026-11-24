package job

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"

	"nasa/nalog"
)

const MaxFanoutSignalLoopWorkers = 256

var (
	ErrFanoutSignalLoop          = errors.New("nadis/job: fanout signal loop rejected")
	ErrFanoutSignalLoopBusy      = errors.New("nadis/job: fanout signal loop owner still active")
	ErrFanoutSignalLoopStopped   = errors.New("nadis/job: fanout signal loop admission closed")
	ErrFanoutSignalLoopAuthority = errors.New("nadis/job: fanout signal loop authority unavailable")
	ErrFanoutSignalLoopUnknown   = errors.New("nadis/job: fanout signal loop control exited unexpectedly")
	ErrFanoutSignalLoopUnsettled = errors.New("nadis/job: fanout signal loop requires reconciliation")
)

var fanoutSignalLoopSequence atomic.Uint64

type FanoutSignalLoop struct {
	state *fanoutSignalLoopState
}

type FanoutSignalLoopStatus struct {
	Started                bool
	Active                 bool
	Stopped                bool
	Paused                 bool
	Unsettled              bool
	Workers                int
	Calling                int
	ControlActive          int
	SubscriptionGeneration uint64
	Notifications          uint64
	Receipts               uint64
	Dropped                uint64
	Processed              uint64
	Invoked                uint64
	Finished               uint64
}

type fanoutSignalLoopState struct {
	mu            sync.Mutex
	consumer      *fanoutNotificationConsumerState
	heartbeat     *heartbeatLoopState
	id            uint64
	workers       int
	retryReady    bool
	startPaused   bool
	started       bool
	active        bool
	stopped       bool
	paused        bool
	unsettled     bool
	calling       int
	control       int
	generation    uint64
	notifications uint64
	receipts      uint64
	dropped       uint64
	processed     uint64
	invoked       uint64
	finished      uint64
	firstErr      error
	idle          chan struct{}
	stop          chan struct{}
	cancel        context.CancelFunc
	readCancel    context.CancelFunc
	events        [3]nalog.EventGate
}

// NewSignalLoop 业务作用：将原通知处理域绑定到同一节点恢复监督，准备固定worker而不另建通知队列或改变业务容量。
// 参数说明：
// - supervisor：同一私有Registry的Fanout恢复监督器，仍由宿主运行、报告inflight及关闭。
// - workers：1至min(MaxFanoutSignalLoopWorkers, 原通知Capacity)的固定处理worker数。
// 返回：未启动的单生命期循环；空处理器、外来owner或越界拒绝。纯构造不订阅、登记、读信号、调用Handler或启动后台任务。
func (c *FanoutNotificationConsumer) NewSignalLoop(supervisor *FanoutHeartbeatSupervisor, workers int) (*FanoutSignalLoop, error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutNotificationConsumer
	}
	if supervisor == nil || supervisor.state == nil || !supervisor.state.recoverable || supervisor.state.registry != c.state.catalog.registry {
		return nil, ErrFanoutSignalLoop
	}
	if workers <= 0 || workers > MaxFanoutSignalLoopWorkers || workers > c.state.capacity {
		return nil, ErrFanoutSignalLoop
	}
	idle := make(chan struct{})
	close(idle)
	return &FanoutSignalLoop{
		state: &fanoutSignalLoopState{
			consumer:  c.state,
			heartbeat: supervisor.state,
			id:        fanoutSignalLoopSequence.Add(1),
			workers:   workers,
			idle:      idle,
			stop:      make(chan struct{}),
		},
	}, nil
}

// Run 业务作用：在原监督器完整ACTIVE确认后有界读取当前代次并同步监督处理worker，所有真实责任结束才交还消费owner。
// 参数说明：
// - ctx：生命期协作取消与可选总期限；正常StopAdmission不取消已受理业务，父取消或失权先关门再通知worker。
// 返回：正常关闭且无未决时成功；原节点或处理失败保固定错误，真正未收口附ErrFanoutSignalLoopUnsettled。不运行心跳、恢复订阅、重发未知请求或注销节点。
func (l *FanoutSignalLoop) Run(ctx context.Context) (err error) {
	if l == nil || l.state == nil {
		return ErrFanoutSignalLoop
	}
	if ctx == nil || ctx.Err() != nil {
		return ErrLayoutContext
	}
	s := l.state
	s.beginSignalLoopControl()
	defer s.endSignalLoopControl()
	if err = s.reserveSignalLoop(); err != nil {
		s.observeSignalLoop(err, false)
		return err
	}
	defer s.releaseSignalLoop()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			err = ErrFanoutSignalLoopUnknown
			s.stopSignalLoop(true)
		}
		status, _ := (&FanoutNotificationConsumer{state: s.consumer}).Status()
		s.mu.Lock()
		s.unsettled = s.unsettled || status.Unsettled != 0
		unsettled, firstErr := s.unsettled, s.firstErr
		s.mu.Unlock()
		err = errors.Join(err, firstErr, ctx.Err())
		if unsettled {
			err = errors.Join(err, ErrFanoutSignalLoopUnsettled)
		}
		s.observeSignalLoop(err, true)
	}()
	jobLogger.Info(
		"RedisJob fanout signal loop started",
		"source_id", s.consumer.catalog.profile.layout.source.id,
		"layout_id", s.consumer.catalog.profile.layout.id,
		"loop_id", s.id,
		"operation", "fanout_signal_loop",
	)
	err = s.runSignalLoop(ctx)
	completed = true
	return err
}

// reserveSignalLoop 业务作用：在真实心跳资格及空闲消费域成立时取得唯一占用，竞争者不得关闭已经健康运行的owner。
// 参数说明: 无。
// 返回：成功保留单生命期责任；未确认、停止或其它owner拒绝。自有订阅节点可在临时暂停中保留循环，不读取信号或操作Redis。
func (s *fanoutSignalLoopState) reserveSignalLoop() error {
	s.mu.Lock()
	closed, active := s.stopped || s.started && !s.active, s.active
	s.mu.Unlock()
	if closed {
		return ErrFanoutSignalLoopStopped
	}
	if active {
		return ErrFanoutSignalLoopBusy
	}
	s.consumer.mu.Lock()
	occupied := s.consumer.signalLoop != nil
	s.consumer.mu.Unlock()
	if occupied {
		return ErrFanoutSignalLoopBusy
	}
	phase, _, sub, err := s.signalLoopPhase()
	if err != nil || phase == fanoutSignalDraining || sub == nil {
		return ErrFanoutSignalLoopAuthority
	}
	if !s.startPaused {
		s.heartbeat.mu.Lock()
		ready := !s.heartbeat.lost && s.heartbeat.recovery == nil && s.heartbeat.intent == ExecutorActive
		s.heartbeat.mu.Unlock()
		if !ready || !sub.ready() {
			return ErrFanoutSignalLoopAuthority
		}
	}
	// 自有会话可能在启动屏障打开后立即断线。占用循环使它随心跳等候，仍由每次读取复验代次。
	c := s.consumer
	c.mu.Lock()
	defer c.mu.Unlock()
	c.executor.mu.Lock()
	defer c.executor.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped || s.started && !s.active || c.stopped || c.executor.stopped || c.catalog.registry.admission.closed() {
		return ErrFanoutSignalLoopStopped
	}
	if s.active || c.signalLoop != nil || c.active != 0 || c.resolving != 0 || c.controlActive != 0 || c.executor.active != 0 || c.executor.controlActive != 0 {
		return ErrFanoutSignalLoopBusy
	}
	// 占用保留到Run最终诊断结束，不能因父取消或持久回执提前让另一循环驱动同一处理域。
	c.signalLoop = s
	s.started, s.active = true, true
	return nil
}

// releaseSignalLoop 业务作用：在全部worker和最终诊断真实退出后交还原消费者唯一占用。
// 参数说明: 无。
// 返回：结束当前生命期，不恢复消费准入或清除未决；Wait仍等待其它有效控制调用的诊断结束。
func (s *fanoutSignalLoopState) releaseSignalLoop() {
	c := s.consumer
	c.mu.Lock()
	s.mu.Lock()
	if c.signalLoop == s {
		c.signalLoop = nil
	}
	s.active, s.paused = false, false
	s.cancel, s.readCancel = nil, nil
	s.mu.Unlock()
	c.mu.Unlock()
}

// String 业务作用：默认格式化不展开原消费域、订阅频道或节点身份。
// 参数说明: 无。
// 返回：固定信号循环类别，不读取当前资格。
func (l FanoutSignalLoop) String() string {
	return "job.FanoutSignalLoop"
}

// GoString 业务作用：详细格式化仍保留私有监督及函数路由。
// 参数说明: 无。
// 返回：固定类别摘要，实际状态须显式调用Snapshot。
func (l FanoutSignalLoop) GoString() string {
	return l.String()
}

// LogValue 业务作用：结构日志不隐式输出原信号或执行器材料。
// 参数说明: 无。
// 返回：固定字符串属性，不改变消费责任。
func (l FanoutSignalLoop) LogValue() slog.Value {
	return slog.StringValue(l.String())
}
