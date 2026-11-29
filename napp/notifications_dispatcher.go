package napp

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"nasa/nalog"
	metrics "nasa/nametrics-core"
	notify "nasa/nanotify-core"
)

var ErrNotificationDispatcherInvalid = errors.New("napp: invalid notification dispatcher")
var ErrNotificationDispatcherUsed = errors.New("napp: notification dispatcher ownership is already claimed")
var ErrNotificationDispatcherNotStarted = errors.New("napp: notification dispatcher is not started")
var ErrNotificationDispatcherInterrupted = errors.New("napp: notification dispatcher did not complete normally")

// NotificationDispatcher 拥有唯一接收端及有限投递执行，业务实现的关闭权仍归宿主。
type NotificationDispatcher struct {
	state *notificationDispatcherState
}

type NotificationDispatcherSnapshot struct {
	SnapshotVersion uint64
	Enabled         bool
	Started         bool
	OwnerClaimed    bool
	Stopping        bool
	Done            bool
	MaxInFlight     int
	Active          int
	Receiving       bool
	Completed       uint64
	Ignored         uint64
	Abnormal        uint64
	Discarded       uint64
	DrainExpired    bool
	LogFailed       bool
}

type notificationDispatcherState struct {
	mu        sync.Mutex
	directory NotificationProviderDirectory
	settings  notify.DispatcherConfig
	producer  notify.NotificationProducer
	receiver  *notify.NotificationReceiver
	enabled   bool
	claimed   bool
	started   bool
	stopping  bool
	doneFlag  bool
	active    int
	receiving bool
	completed uint64
	ignored   uint64
	abnormal  uint64
	discarded uint64
	expired   bool
	limit     time.Time
	result    error
	stopOnce  sync.Once
	stop      chan struct{}
	wake      chan struct{}
	done      chan struct{}
	logFailed atomic.Bool
	waits     [3]nalog.EventGate
	declines  [6]nalog.EventGate
}

// NewNotificationDispatcher 业务作用：从原冻结渠道目录建立唯一有界队列与接收责任，不提前执行通知或取得业务客户端关闭权。
// 参数说明：
// - directory：已经封口的原同代目录，最多32个引用，公开句柄后续重赋不改变本实例。
// 返回：尚未启动的独立宿主执行域；无引用时不分配通知队列，非法目录拒绝，不创建goroutine或监听器。
func NewNotificationDispatcher(directory *NotificationProviderDirectory) (*NotificationDispatcher, error) {
	if directory == nil || directory.state == nil {
		observeNotificationDispatcherRejection(nil, nil, ErrNotificationDispatcherInvalid)
		return nil, ErrNotificationDispatcherInvalid
	}
	frozen := *directory
	state := &notificationDispatcherState{
		directory: frozen,
		settings:  frozen.state.dispatcher,
		stop:      make(chan struct{}),
		wake:      make(chan struct{}, 1),
		done:      make(chan struct{}),
	}
	if len(frozen.state.references) != 0 {
		producer, receiver, err := notify.NewNotificationQueue(frozen.state.references, state.settings.QueueCapacity)
		if err != nil {
			return nil, err
		}
		state.producer, state.receiver, state.enabled = producer, receiver, true
	}
	return &NotificationDispatcher{state: state}, nil
}

// Producer 业务作用：借出本实例的有界生产端，供固定规则装配，不交出唯一接收权。
// 参数说明: 无。
// 返回：启用队列时的原句柄及true，无引用为false；零值拒绝，不启动投递。
func (d *NotificationDispatcher) Producer() (notify.NotificationProducer, bool, error) {
	if d == nil || d.state == nil {
		return notify.NotificationProducer{}, false, ErrNotificationDispatcherInvalid
	}
	return d.state.producer, d.state.enabled, nil
}

// Route 业务作用：按原引用目录装配生产路由，default自动使用进程未安装时忽略的可选门禁。
// 参数说明：
// - providerID：原计划固定引用，不动态增建渠道。
// 返回：原队列路由及true；未知或未启用为false，零执行域拒绝，不调用业务实现。
func (d *NotificationDispatcher) Route(providerID string) (notify.AlertRoute, bool, error) {
	if d == nil || d.state == nil {
		return notify.AlertRoute{}, false, ErrNotificationDispatcherInvalid
	}
	if providerID == notify.DefaultProviderID {
		route, ok := d.state.producer.DefaultRoute()
		return route, ok, nil
	}
	route, ok := d.state.producer.Route(providerID)
	return route, ok, nil
}

// MetricsSource 业务作用：把本实例唯一队列的真实累计交给中立出口，不创建第二份观察域。
// 参数说明：
// - config：完整目录与标签预算，无引用时仍校验预算合法性。
// 返回：启用时的原Reader及true，无引用为false；不接管出口或客户端关闭权。
func (d *NotificationDispatcher) MetricsSource(config notify.QueueMetricsConfig) (*notify.QueueMetricsSource, bool, error) {
	if d == nil || d.state == nil {
		return nil, false, ErrNotificationDispatcherInvalid
	}
	if !d.state.enabled {
		if _, err := metrics.NewCatalog(nil, config.CatalogLimits); err != nil {
			return nil, false, err
		}
		if config.DomainLimits.MaxCombinations < 1 || config.DomainLimits.MaxCombinations > metrics.MaxMetricSeries || config.DomainLimits.MaxLabelBytes < 1 || config.DomainLimits.MaxLabelBytes > metrics.MaxSnapshotLabelBytes {
			return nil, false, metrics.ErrInvalid
		}
		return nil, false, nil
	}
	reader, err := d.state.producer.MetricsSource(config)
	return reader, err == nil, err
}

// Start 业务作用：显式把唯一运行权交给受管控制任务，投递和接收任务均由本实例真实排干。
// 参数说明：
// - ctx：停止信号及任务元数据；绝对期限同时限制停机排干，入口取消不启动。
// 返回：唯一受理成功；重复或已停止拒绝，不等通知完成，后续Close或Wait观察真实退出。
func (d *NotificationDispatcher) Start(ctx context.Context) error {
	return d.start(ctx, nil)
}

// start 业务作用：由独立宿主或已开闸应用接管原执行域，与停机竞争时只保留已受理的消费责任。
// 参数说明：
// - ctx：原宿主停止信号、期限和任务元数据。
// - gate：应用的原共享门禁，独立宿主传 nil。
// 返回：独占运行权已移交后台任务时成功；关闸、取消及重复受理不会创建消费任务。
func (d *NotificationDispatcher) start(ctx context.Context, gate *Gate) error {
	if d == nil || d.state == nil || ctx == nil {
		observeNotificationDispatcherRejection(nil, ctx, ErrNotificationDispatcherInvalid)
		return ErrNotificationDispatcherInvalid
	}
	state := d.state
	if err := ctx.Err(); err != nil {
		observeNotificationDispatcherRejection(state, ctx, err)
		return err
	}
	stop := ctx.Done()
	deadline, _ := ctx.Deadline()
	base := context.WithoutCancel(ctx)
	claim := func() error {
		state.mu.Lock()
		defer state.mu.Unlock()
		if state.claimed || state.stopping {
			return ErrNotificationDispatcherUsed
		}
		// 与停止控制共用原锁，先发布唯一运行权，再由实际任务持有接收、投递与排干。
		state.claimed = true
		state.started = true
		return nil
	}
	var err error
	if gate == nil {
		err = claim()
	} else {
		// Gate 只包住无 I/O 的认领，先发生的关闸阻止尚未接管的队列执行外部投递。
		err = gate.Admit(claim)
	}
	if err != nil {
		observeNotificationDispatcherRejection(state, ctx, err)
		return err
	}
	go state.runNotificationOwner(base, stop, deadline, false)
	return nil
}

// Run 业务作用：以同步宿主入口启动唯一执行域，并等待全部真实投递、接收与终态日志退出。
// 参数说明：
// - ctx：停止信号、最大绝对期限及任务身份，取消后仍等待真实排干，不强制结束业务代码。
// 返回：执行域完全退出后的结果，入口失败不启动；宿主需要有限观察时另用Close或Wait。
func (d *NotificationDispatcher) Run(ctx context.Context) error {
	if d == nil || d.state == nil {
		observeNotificationDispatcherRejection(nil, ctx, ErrNotificationDispatcherInvalid)
		return ErrNotificationDispatcherInvalid
	}
	state := d.state
	if err := (&NotificationDispatcher{state: state}).Start(ctx); err != nil {
		return err
	}
	<-state.done
	state.mu.Lock()
	defer state.mu.Unlock()
	return state.result
}

// StopAdmission 业务作用：无日志I/O永久关闭所有旧生产路由并请求本实例开始有限排干。
// 参数说明: 无。
// 返回：幂等，不等待业务代码或日志退出，不归还仍在执行的容量；零值无副作用。
func (d *NotificationDispatcher) StopAdmission() {
	if d != nil && d.state != nil {
		d.state.requestNotificationStop()
	}
}

// requestNotificationStop 业务作用：在控制权收口后唤醒受管执行域，避免停机被持续生产或日志阻塞延长。
// 参数说明: 无。
// 返回：全部旧路由已撤接受权再发布停止信号，不执行外部回调。
func (s *notificationDispatcherState) requestNotificationStop() {
	s.stopOnce.Do(func() {
		s.mu.Lock()
		s.stopping = true
		s.mu.Unlock()
		s.producer.Close()
		close(s.stop)
	})
}

// Close 业务作用：先停止生产再观察真实排干；未启动实例只清除队列，不在准备失败后发送业务通知。
// 参数说明：
// - ctx：本次观察预算，更早绝对期限还会缩短原排干预算；观察取消不证明执行退出。
// 返回：真实退出结果或本次原等待错误，未退出的worker及日志责任持续由本实例持有，不能据超时关闭业务客户端。
func (d *NotificationDispatcher) Close(ctx context.Context) error {
	if d == nil || d.state == nil || ctx == nil {
		observeNotificationDispatcherRejection(nil, ctx, ErrNotificationDispatcherInvalid)
		return ErrNotificationDispatcherInvalid
	}
	state := d.state
	state.requestNotificationStop()
	state.mu.Lock()
	claimDiscard := !state.claimed
	if claimDiscard {
		// 未取得Ready运行权的消息只能清除，不能借关闭入口启动渠道调用。
		state.claimed = true
	}
	state.mu.Unlock()
	if claimDiscard {
		go state.runNotificationOwner(context.WithoutCancel(ctx), nil, time.Time{}, true)
	}
	if deadline, ok := ctx.Deadline(); ok {
		state.shortenNotificationDrain(deadline)
	}
	return state.waitNotificationOwner(ctx)
}

// shortenNotificationDrain 业务作用：只缩短原停机上界，不让多个关闭观察重新延长已开始的排干。
// 参数说明：
// - deadline：调用方固定的绝对最大期限，零值不作为新的限制。
// 返回：更新原最早上界并合并唤醒，控制锁内不执行日志或context方法。
func (s *notificationDispatcherState) shortenNotificationDrain(deadline time.Time) {
	if deadline.IsZero() {
		return
	}
	s.mu.Lock()
	if s.limit.IsZero() || deadline.Before(s.limit) {
		s.limit = deadline
	}
	s.mu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Wait 业务作用：仅观察已受理执行域的真实完成，不额外请求停止或占用新的投递名额。
// 参数说明：
// - ctx：本次等待预算，等待结束不截断真实执行或关闭日志。
// 返回：原退出结果或本次原等待错误，尚未Start或Close时拒绝；已完成优先于同时出现的观察取消。
func (d *NotificationDispatcher) Wait(ctx context.Context) error {
	if d == nil || d.state == nil || ctx == nil {
		observeNotificationDispatcherRejection(nil, ctx, ErrNotificationDispatcherInvalid)
		return ErrNotificationDispatcherInvalid
	}
	return d.state.waitNotificationOwner(ctx)
}

// waitNotificationOwner 业务作用：复用同一个完成凭据，防止观察期限被误认为真实worker已经退出。
// 参数说明：
// - ctx：原观察预算和任务元数据。
// 返回：真实完成时的固定结果或原ctx错误，不调用错误方法，观察日志不持控制锁。
func (s *notificationDispatcherState) waitNotificationOwner(ctx context.Context) error {
	s.mu.Lock()
	claimed := s.claimed
	s.mu.Unlock()
	if !claimed {
		observeNotificationDispatcherRejection(s, ctx, ErrNotificationDispatcherNotStarted)
		return ErrNotificationDispatcherNotStarted
	}
	select {
	case <-s.done:
		observeNotificationDispatcherWait(s, ctx, nil)
		return s.notificationOwnerResult()
	default:
	}
	if err := ctx.Err(); err != nil {
		observeNotificationDispatcherWait(s, ctx, err)
		return err
	}
	select {
	case <-s.done:
		observeNotificationDispatcherWait(s, ctx, nil)
		return s.notificationOwnerResult()
	case <-ctx.Done():
		select {
		case <-s.done:
			observeNotificationDispatcherWait(s, ctx, nil)
			return s.notificationOwnerResult()
		default:
		}
		err := ctx.Err()
		if err == nil {
			// 关闭信号没有取消证据不能充当真实完成凭据，拒绝此观察但保留原执行域的全部在途责任。
			err = ErrNotificationDispatcherInvalid
		}
		observeNotificationDispatcherWait(s, ctx, err)
		return err
	}
}

// notificationOwnerResult 业务作用：只在原完成凭据成立后读取固定终态，不借结果查询改变生命周期。
// 参数说明: 无。
// 返回：原执行域最终结果，不展开渠道或宿主错误。
func (s *notificationDispatcherState) notificationOwnerResult() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.result
}

// Snapshot 业务作用：交付固定执行规模与真实阶段，不把queue深度或context到期当成worker完成。
// 参数说明: 无。
// 返回：同锁完整值副本，Active包含投递defer与终态日志，Receiving另占一个预留名额；零值拒绝。
func (d *NotificationDispatcher) Snapshot() (NotificationDispatcherSnapshot, error) {
	if d == nil || d.state == nil {
		return NotificationDispatcherSnapshot{}, ErrNotificationDispatcherInvalid
	}
	s := d.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return NotificationDispatcherSnapshot{
		SnapshotVersion: s.directory.state.version,
		Enabled:         s.enabled,
		Started:         s.started,
		OwnerClaimed:    s.claimed,
		Stopping:        s.stopping,
		Done:            s.doneFlag,
		MaxInFlight:     s.settings.MaxInFlight,
		Active:          s.active,
		Receiving:       s.receiving,
		Completed:       s.completed,
		Ignored:         s.ignored,
		Abnormal:        s.abnormal,
		Discarded:       s.discarded,
		DrainExpired:    s.expired,
		LogFailed:       s.logFailed.Load(),
	}, nil
}
