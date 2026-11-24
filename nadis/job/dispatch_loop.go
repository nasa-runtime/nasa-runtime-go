package job

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"nasa/nalog"
)

const MaxDispatchLoopWorkers = 256

var (
	ErrDispatchLoop          = errors.New("nadis/job: dispatch loop declaration rejected")
	ErrDispatchLoopBusy      = errors.New("nadis/job: dispatch loop owner still active")
	ErrDispatchLoopStopped   = errors.New("nadis/job: dispatch loop admission closed")
	ErrDispatchLoopUnknown   = errors.New("nadis/job: dispatch loop worker exited unexpectedly")
	ErrDispatchLoopUnsettled = errors.New("nadis/job: dispatch loop messages require reconciliation")
)

var dispatchLoopSequence atomic.Uint64

type DispatchLoop struct {
	state *dispatchLoopState
}

type DispatchLoopStatus struct {
	Started   bool
	Active    bool
	Stopped   bool
	Paused    bool
	Unsettled bool
	Workers   int
	Calling   int
	Polls     uint64
	Received  uint64
	Invoked   uint64
	Finished  uint64
}

type dispatchLoopState struct {
	consumer  *dispatchConsumerState
	heartbeat *heartbeatLoopState
	mu        sync.Mutex
	id        uint64
	workers   int
	started   bool
	active    bool
	stopped   bool
	paused    bool
	unsettled bool
	calling   int
	next      int
	nextPoll  []time.Time
	readRetry []dispatchReadRetry
	polls     uint64
	received  uint64
	invoked   uint64
	finished  uint64
	firstErr  error
	idle      chan struct{}
	stop      chan struct{}
	cancel    context.CancelFunc
	events    [8]nalog.EventGate
}

// NewDispatchLoop 业务作用：为原冻结普通消费者建立有界轮询owner，所有worker同步复用原单条读取与真实业务责任。
// 参数说明：
// - workers：1至min(MaxDispatchLoopWorkers, ExecutorCapacity)的固定worker数，不扩大消费者和单Worker的原容量。
// 返回：未启动、未登记且不拥有客户端的单生命期句柄；空消费者或越界拒绝，不建立额外消息队列或新路由。
func (c *DispatchConsumer) NewDispatchLoop(workers int) (*DispatchLoop, error) {
	if c == nil || c.state == nil {
		return nil, ErrDispatchConsumer
	}
	if workers <= 0 || workers > MaxDispatchLoopWorkers || workers > int(c.state.catalog.profile.description.Config.ExecutorCapacity) {
		return nil, ErrDispatchLoop
	}
	idle := make(chan struct{})
	close(idle)
	return &DispatchLoop{state: &dispatchLoopState{
		consumer: c.state,
		id:       dispatchLoopSequence.Add(1),
		workers:  workers,
		nextPoll: make([]time.Time, len(c.state.bindings)),
		idle:     idle,
		stop:     make(chan struct{}),
	}}, nil
}

// Run 业务作用：显式运行固定消费worker并独立监督原节点与消费准入，所有真实I/O、业务和日志退出后才交还生命周期。
// 参数说明：
// - ctx：循环生命期取消及可选总期限，单次读取和业务仍受原消费者及节点窗口约束。
// 返回：正常停止真实排干时成功，故障或取消保留固定错误，未解决消息附ErrDispatchLoopUnsettled；不自动登记、运行心跳、重发未知读取、注销或关闭来源。
func (l *DispatchLoop) Run(ctx context.Context) (err error) {
	if l == nil || l.state == nil {
		return ErrDispatchLoop
	}
	if ctx == nil || ctx.Err() != nil {
		return ErrLayoutContext
	}
	s := l.state
	s.consumer.executor.runtime.beginRuntimeControl()
	defer s.consumer.executor.runtime.endRuntimeControl()
	if err = s.reserveDispatchLoop(); err != nil {
		s.observeDispatchLoop(err, false)
		return err
	}
	defer s.finishDispatchLoop()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			err = ErrDispatchLoopUnknown
			s.stopDispatchLoop(true)
		}
		status, _ := (&DispatchConsumer{state: s.consumer}).Status()
		s.mu.Lock()
		if status.Unsettled != 0 {
			s.unsettled = true
		}
		pending, firstErr := s.unsettled, s.firstErr
		s.mu.Unlock()
		err = errors.Join(err, firstErr, ctx.Err())
		if pending {
			err = errors.Join(err, ErrDispatchLoopUnsettled)
		}
		s.observeDispatchLoop(err, true)
	}()
	err = s.runDispatchLoop(ctx)
	completed = true
	return err
}

// reserveDispatchLoop 业务作用：在消费者与内部执行域仍开放时保留唯一轮询占用，避免竞争者重置游标或停止健康owner。
// 参数说明: 无。
// 返回：取得单生命期责任为nil；停止、重启、活动消费者或其它loop均拒绝，不读取消息或改变其所有权。
func (s *dispatchLoopState) reserveDispatchLoop() error {
	s.mu.Lock()
	closed, active := s.consumer.admission.closed() || s.stopped || s.started && !s.active, s.active
	s.mu.Unlock()
	if closed {
		return ErrDispatchLoopStopped
	}
	if active {
		return ErrDispatchLoopBusy
	}
	phase, _, err := s.dispatchNodeState()
	if err != nil {
		return err
	}
	if phase == dispatchNodeDraining {
		return ErrHandlerAuthority
	}
	c := s.consumer
	c.mu.Lock()
	defer c.mu.Unlock()
	c.executor.mu.Lock()
	defer c.executor.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.consumer.admission.closed() || s.stopped || c.stopped || c.executor.stopped || s.started && !s.active {
		return ErrDispatchLoopStopped
	}
	if s.active || c.loop != nil || c.active != 0 {
		return ErrDispatchLoopBusy
	}
	// 先保留原消费者唯一loop，固定worker启动后仍须各自通过原节点与消息读取门禁。
	c.loop = s
	s.started, s.active = true, true
	s.idle = make(chan struct{})
	return nil
}

// stopDispatchLoop 业务作用：先关闭本owner的消费与内部执行新准入，再按需要协作取消，避免取消先于门禁而开启新业务。
// 参数说明：
// - force：父取消、节点失权或内部异常时通知已受理任务；正常排干仅停止后续轮次。
// 返回：首次停止为true，重复为false；未取得消费者控制权的句柄只关闭自身，不干扰已有owner，不丢弃真实责任。
func (s *dispatchLoopState) stopDispatchLoop(force bool) bool {
	c := s.consumer
	c.mu.Lock()
	c.executor.mu.Lock()
	s.mu.Lock()
	changed := !s.stopped
	if c.loop == s {
		// 两层新准入必须在取消和日志之前同时关闭，原在跑Handler的续租与真实退出仍由其owner承担。
		c.executor.runtime.protectRuntimeHandler(false)
		c.admission.close()
		c.stopped, c.executor.stopped = true, true
	}
	if changed {
		s.stopped = true
		close(s.stop)
	}
	cancel := s.cancel
	s.mu.Unlock()
	c.executor.mu.Unlock()
	c.mu.Unlock()
	if force && cancel != nil {
		cancel()
	}
	return changed
}

// StopAdmission 业务作用：停止本owner新的读取与执行，保留当前已受理业务及其续租直至真实退出。
// 参数说明: 无。
// 返回：幂等关闭成功；不取消当前合法Handler、不撤销节点、不停止心跳或伪造远端消息处置。
func (l *DispatchLoop) StopAdmission() error {
	if l == nil || l.state == nil {
		return ErrDispatchLoop
	}
	s := l.state
	s.consumer.executor.runtime.beginRuntimeControl()
	defer s.consumer.executor.runtime.endRuntimeControl()
	if s.stopDispatchLoop(false) {
		jobLogger.Info("RedisJob dispatch loop admission stopped", "source_id", s.consumer.catalog.profile.layout.source.id, "layout_id", s.consumer.catalog.profile.layout.id, "loop_id", s.id, "operation", "dispatch_loop")
	}
	return nil
}

// finishDispatchLoop 业务作用：所有worker与最终循环日志真实退出后解除唯一占用，不通过等待取消提前交接消费器。
// 参数说明: 无。
// 返回：发布本生命期idle；保留未知消息事实及已经关闭的两层准入，不重新开放来源。
func (s *dispatchLoopState) finishDispatchLoop() {
	c := s.consumer
	c.mu.Lock()
	s.mu.Lock()
	if c.loop == s {
		c.loop = nil
	}
	s.active, s.paused = false, false
	close(s.idle)
	s.mu.Unlock()
	c.mu.Unlock()
}

// Wait 业务作用：等待本轮询生命期及所有真实读取、业务、续租与日志排干，不以超时清除未解决消息。
// 参数说明：
// - ctx：本次等待预算，可无deadline；尚未Run的idle不阻止此后启动。
// 返回：真实idle且无未决为nil，取消保留责任并返回ctx错误，已排干但未解决返回ErrDispatchLoopUnsettled。不注销节点或关闭借用客户端。
func (l *DispatchLoop) Wait(ctx context.Context) error {
	if l == nil || l.state == nil {
		return ErrDispatchLoop
	}
	if ctx == nil {
		return ErrLayoutContext
	}
	s := l.state
	s.mu.Lock()
	idle := s.idle
	s.mu.Unlock()
	select {
	case <-idle:
		s.mu.Lock()
		pending := s.unsettled
		s.mu.Unlock()
		if pending {
			return ErrDispatchLoopUnsettled
		}
		s.recoverDispatchLoop(7)
		return nil
	case <-ctx.Done():
		s.observeDispatchLoop(ctx.Err(), false)
		return ctx.Err()
	}
}

// Snapshot 业务作用：观察本轮询owner真实责任和完整返回计数，不把意图、空轮或取消当成消息已处理。
// 参数说明: 无。
// 返回：独立标量；空句柄拒绝，不展开任务、Run、Stream或身份，不授予消费权。
func (l *DispatchLoop) Snapshot() (DispatchLoopStatus, error) {
	if l == nil || l.state == nil {
		return DispatchLoopStatus{}, ErrDispatchLoop
	}
	s := l.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return DispatchLoopStatus{
		Started:   s.started,
		Active:    s.active,
		Stopped:   s.stopped || s.consumer.admission.closed(),
		Paused:    s.paused,
		Unsettled: s.unsettled,
		Workers:   s.workers,
		Calling:   s.calling,
		Polls:     s.polls,
		Received:  s.received,
		Invoked:   s.invoked,
		Finished:  s.finished,
	}, nil
}

// String 业务作用：默认格式化不展开消费资源、任务或未决消息材料。
// 参数说明: 无。
// 返回：固定轮询类别摘要，不触发节点或消息读取。
func (l DispatchLoop) String() string {
	return "job.DispatchLoop"
}

// GoString 业务作用：详细格式化继续保留轮询owner及消息材料私有。
// 参数说明: 无。
// 返回：固定类别摘要，当前责任须显式调用Snapshot观察。
func (l DispatchLoop) GoString() string {
	return l.String()
}

// LogValue 业务作用：结构日志不隐式展开轮询关联的消费器与原节点身份。
// 参数说明: 无。
// 返回：固定类别属性，不改变消费准入或处置责任。
func (l DispatchLoop) LogValue() slog.Value {
	return slog.StringValue(l.String())
}
