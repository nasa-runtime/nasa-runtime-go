package job

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"nasa/nalog"
)

var (
	ErrHeartbeatLoop            = errors.New("nadis/job: heartbeat loop declaration rejected")
	ErrHeartbeatLoopBusy        = errors.New("nadis/job: heartbeat loop owner still active")
	ErrHeartbeatLoopStopped     = errors.New("nadis/job: heartbeat loop admission closed")
	ErrHeartbeatLoopUnconfirmed = errors.New("nadis/job: heartbeat loop requires complete active registration")
	ErrHeartbeatLoopUnknown     = errors.New("nadis/job: heartbeat loop call exited without a complete result")
	ErrHeartbeatLoopUnsettled   = errors.New("nadis/job: heartbeat loop persistence requires reconciliation")
	errHeartbeatRecoveryActive  = errors.New("nadis/job: heartbeat recovery owns current call")
)

var heartbeatLoopSequence atomic.Uint64

type HeartbeatLoop struct {
	state *heartbeatLoopState
}

type HeartbeatLoopStatus struct {
	Started                  bool
	Active                   bool
	Calling                  bool
	Stopped                  bool
	Unsettled                bool
	State                    ExecutorState
	Inflight                 int32
	Attempts                 uint64
	Acknowledged             uint64
	LastAcknowledgedRevision int64
	SubscriptionBound        bool
	SubscriptionGeneration   uint64
	SubscriptionLost         bool
}

type heartbeatLoopState struct {
	registry             *executorRegistryState
	mu                   sync.Mutex
	id                   uint64
	started              bool
	active               bool
	calling              bool
	stopped              bool
	unsettled            bool
	intent               ExecutorState
	inflight             int32
	attempts             uint64
	acknowledged         uint64
	lastRevision         int64
	idle                 chan struct{}
	stop                 chan struct{}
	wake                 chan struct{}
	subscription         *fanoutSubscriptionState
	generation           uint64
	lost                 bool
	lossReported         bool
	recoverable          bool
	explicitDrain        bool
	finishDraining       bool
	recovery             *fanoutHeartbeatRecovery
	recoveryAttempts     uint64
	recoveryAcknowledged uint64
	recovered            uint64
	recoveryEvents       [2]nalog.EventGate
	events               [7]nalog.EventGate
}

type heartbeatLoopCall struct {
	done     chan struct{}
	cancel   context.CancelFunc
	intent   ExecutorState
	inflight int32
	first    bool
	result   ExecutorHeartbeatResult
	err      error
	entered  bool
	abnormal bool
	lost     bool
}

// NewHeartbeatLoop 业务作用：为原普通注册表建立单生命期心跳owner，保留同一节点登记、连续修订和真实退出责任。
// 参数说明: 无。
// 返回：未启动、未登记且不拥有客户端的循环句柄；空注册表或含Fanout能力拒绝。Run时仍须复验完整ACTIVE登记，不把本地声明当作节点资格。
func (r *ExecutorRegistry) NewHeartbeatLoop() (*HeartbeatLoop, error) {
	if r == nil || r.state == nil {
		return nil, ErrExecutorRegistry
	}
	for _, declaration := range r.state.declarations {
		if declaration.description.FanoutCapable {
			return nil, ErrHeartbeatLoop
		}
	}
	return newHeartbeatLoop(r.state, nil), nil
}

// Report 业务作用：保存后续逻辑心跳的显式状态和在途观测，当前已冻结请求不因新的意图被替换。
// 参数说明：
// - state：ACTIVE或DRAINING意图，本句柄请求DRAINING后不能回到ACTIVE，不代表远端已确认或本地Handler已排干。
// - inflight：非负在途Handler观测值，不证明任务存在或扩大本地容量。
// 返回：原意图已保存；零句柄、非法状态或停止后拒绝。状态变化可唤醒下一轮，计数变化不制造额外并发或任意频率心跳。
func (l *HeartbeatLoop) Report(state ExecutorState, inflight int32) error {
	if l == nil || l.state == nil {
		return ErrHeartbeatLoop
	}
	if (state != ExecutorActive && state != ExecutorDraining) || inflight < 0 {
		return ErrHeartbeatLoop
	}
	s := l.state
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return ErrHeartbeatLoopStopped
	}
	// 排干意图可能已经进入当前或下一次持久发布，不能通过后来的报告隐式恢复普通节点准入。
	if s.intent == ExecutorDraining && state == ExecutorActive {
		s.mu.Unlock()
		return ErrHeartbeatLoop
	}
	changed := s.intent != state
	if state == ExecutorDraining {
		// 宿主显式排干是永久业务意图，订阅故障恢复不能解除这个门禁。
		s.explicitDrain = true
	}
	s.intent, s.inflight = state, inflight
	if changed {
		select {
		case s.wake <- struct{}{}:
		default:
		}
	}
	s.mu.Unlock()
	if changed {
		name, _ := state.WireName()
		jobLogger.Info("RedisJob heartbeat loop intent changed", "source_id", s.registry.profile.layout.source.id, "layout_id", s.registry.profile.layout.id, "loop_id", s.id, "operation", "heartbeat_loop", "state", name)
	}
	return nil
}

// Run 业务作用：显式维护原节点周期心跳，并独立于真实RPC及日志按最后保守单调窗口监督撤权。
// 参数说明：
// - ctx：循环生命期的协作取消，可无deadline；每次心跳另受30秒及当前节点剩余窗口约束。
// 返回：显式停止且真实排干时成功，取消或故障返回固定错误；未知事实同时保留ErrHeartbeatLoopUnsettled。不自动Register、重发Unknown、注销或关闭借用客户端，同Registry最多一个真实owner且本句柄不能重启。
func (l *HeartbeatLoop) Run(ctx context.Context) (err error) {
	if l == nil || l.state == nil {
		return ErrHeartbeatLoop
	}
	if ctx == nil || ctx.Err() != nil {
		return ErrLayoutContext
	}
	s := l.state
	if err = s.reserveHeartbeatLoop(); err != nil {
		s.observeHeartbeatLoop(err, false)
		return err
	}
	// 真实调用与最终日志都结束后才释放节点的唯一loop占用，等待取消不能提前交接owner。
	defer s.finishHeartbeatLoop()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			err = ErrHeartbeatLoopUnknown
			// 主控异常不能留下可继续发布的节点，内层已经等待所有真实调用退出。
			s.stopHeartbeatLoop()
		}
		s.mu.Lock()
		unsettled := s.unsettled
		s.mu.Unlock()
		if unsettled {
			err = errors.Join(err, ErrHeartbeatLoopUnsettled)
		}
		if ctx.Err() != nil {
			err = errors.Join(err, ctx.Err())
		}
		s.observeHeartbeatLoop(err, true)
	}()
	err = s.runHeartbeatLoop(ctx)
	completed = true
	return err
}

// reserveHeartbeatLoop 业务作用：原注册表与loop在同一锁序内取得唯一控制责任，失败竞争者不能撤销健康owner。
// 参数说明: 无。
// 返回：仅完整ACTIVE登记、全部未退役声明已确认且旧窗口仍有效时受理；Fanout还须原订阅当前代次完整就绪。未决、撤权、活动命令或其它loop均拒绝而不改写其权威。
func (s *heartbeatLoopState) reserveHeartbeatLoop() error {
	r := s.registry
	s.mu.Lock()
	subscription := s.subscription
	s.mu.Unlock()
	if subscription != nil && !subscription.ready() {
		return ErrFanoutSubscriptionUnavailable
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return ErrHeartbeatLoopStopped
	}
	if s.active {
		return ErrHeartbeatLoopBusy
	}
	if s.started {
		return ErrHeartbeatLoopStopped
	}
	if r.heartbeatLoop != nil || r.active {
		return ErrHeartbeatLoopBusy
	}
	if err := r.checkLivenessLocked(time.Now()); err != nil {
		return err
	}
	if r.authorityStarted.IsZero() || r.registrationUncertain || r.pendingHeartbeat != nil || r.confirmedState != "ACTIVE" || r.unregistered {
		return ErrHeartbeatLoopUnconfirmed
	}
	confirmed := 0
	for _, declaration := range r.declarations {
		if _, retired := r.retiredCapabilities[declaration]; retired {
			continue
		}
		if _, exists := r.confirmedWorkers[declaration]; !exists {
			return ErrHeartbeatLoopUnconfirmed
		}
		confirmed++
	}
	if confirmed == 0 {
		return ErrHeartbeatLoopUnconfirmed
	}
	if s.subscription != nil {
		s.subscription.mu.Lock()
		defer s.subscription.mu.Unlock()
		generation := s.subscription.status.Generation
		// 全部ACK与同代次健康窗口必须仍成立；失效与owner发布共用会话锁，迟到启动不得取得ACTIVE权威。
		if !s.subscription.currentGenerationLocked(generation) {
			return ErrFanoutSubscriptionUnavailable
		}
		s.generation = generation
	}
	// 先保留原Registry的唯一占用再启动真实周期，竞争者不能同时为一个节点推进两条心跳序列。
	r.heartbeatLoop = s
	s.started, s.active = true, true
	s.idle = make(chan struct{})
	return nil
}

// stopHeartbeatLoop 业务作用：先关闭原节点与本loop的后续准入，再通知主控取消，避免日志或迟到ACK重新开放节点。
// 参数说明: 无。
// 返回：首次关闭为true，重复关闭为false；未取得原registry控制权的句柄只关闭自身，不影响其它健康owner，不等待真实I/O。
func (s *heartbeatLoopState) stopHeartbeatLoop() bool {
	r := s.registry
	r.mu.Lock()
	s.mu.Lock()
	changed := !s.stopped
	// 只有实际owner可以撤销节点，未启动或抢占失败的句柄不能干扰已有健康循环。
	if r.heartbeatLoop == s {
		r.admission.close()
		r.withdrawn = true
	}
	if changed {
		s.stopped = true
		close(s.stop)
	}
	s.mu.Unlock()
	r.mu.Unlock()
	return changed
}

// StopAdmission 业务作用：立即撤销本owner控制的节点并停止后续心跳，保留真实命令、日志和注销责任。
// 参数说明: 无。
// 返回：幂等停止成功；不伪造DRAINING确认、Handler排干或远端注销，优雅排干应先停止消费并继续发布DRAINING心跳。
func (l *HeartbeatLoop) StopAdmission() error {
	if l == nil || l.state == nil {
		return ErrHeartbeatLoop
	}
	s := l.state
	if s.stopHeartbeatLoop() {
		jobLogger.Info("RedisJob heartbeat loop admission stopped", "source_id", s.registry.profile.layout.source.id, "layout_id", s.registry.profile.layout.id, "loop_id", s.id, "operation", "heartbeat_loop")
	}
	return nil
}

// finishHeartbeatLoop 业务作用：真实调用与最终日志全部退出后才解除唯一loop占用，未知持久事实继续留存。
// 参数说明: 无。
// 返回：发布idle通知；不重新开放原Registry、不清除pending心跳或注销责任。
func (s *heartbeatLoopState) finishHeartbeatLoop() {
	r := s.registry
	r.mu.Lock()
	s.mu.Lock()
	if r.heartbeatLoop == s {
		r.heartbeatLoop = nil
	}
	s.active = false
	close(s.idle)
	s.mu.Unlock()
	r.mu.Unlock()
}

// Wait 业务作用：等待本loop及其真实心跳和日志退出，明确区分资源排干与未知持久事实。
// 参数说明：
// - ctx：本次等待预算，可无deadline；取消不释放loop或底层操作责任。
// 返回：真实idle且无未知事实时成功；超时保留责任并返回ctx错误，已排干但仍未解决返回ErrHeartbeatLoopUnsettled。尚未Run时的idle不阻止此后启动，不证明远端已注销。
func (l *HeartbeatLoop) Wait(ctx context.Context) error {
	if l == nil || l.state == nil {
		return ErrHeartbeatLoop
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
		unsettled := s.unsettled
		s.mu.Unlock()
		if unsettled {
			return ErrHeartbeatLoopUnsettled
		}
		s.recoverHeartbeatLoopWait()
		return nil
	case <-ctx.Done():
		s.observeHeartbeatLoop(ctx.Err(), false)
		return ctx.Err()
	}
}

// Snapshot 业务作用：观察本loop启动、真实在途、冻结报告与完整ACK计数，不将意图或资源idle解释为节点授权。
// 参数说明: 无。
// 返回：固定独立值；空句柄拒绝，不读取Redis、不记录身份和请求材料或恢复准入。
func (l *HeartbeatLoop) Snapshot() (HeartbeatLoopStatus, error) {
	if l == nil || l.state == nil {
		return HeartbeatLoopStatus{}, ErrHeartbeatLoop
	}
	s := l.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.heartbeatSnapshotLocked(), nil
}

// heartbeatSnapshotLocked 业务作用：在单个控制锁临界区提供一致的心跳标量观察，供普通和可恢复owner共用。
// 参数说明: 无。
// 返回：独立快照；调用方持mu，观察不授予节点或订阅资格。
func (s *heartbeatLoopState) heartbeatSnapshotLocked() HeartbeatLoopStatus {
	return HeartbeatLoopStatus{
		Started:                  s.started,
		Active:                   s.active,
		Calling:                  s.calling,
		Stopped:                  s.stopped,
		Unsettled:                s.unsettled,
		State:                    s.intent,
		Inflight:                 s.inflight,
		Attempts:                 s.attempts,
		Acknowledged:             s.acknowledged,
		LastAcknowledgedRevision: s.lastRevision,
		SubscriptionBound:        s.subscription != nil,
		SubscriptionGeneration:   s.generation,
		SubscriptionLost:         s.lost,
	}
}
