package job

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"sync"
	"time"
)

const MaxFanoutSubscriptionBuckets = 64

var (
	ErrFanoutSubscription            = errors.New("nadis/job: fanout subscription rejected")
	ErrFanoutSubscriptionUnavailable = errors.New("nadis/job: fanout subscription unavailable")
	ErrFanoutSubscriptionCleanup     = errors.New("nadis/job: fanout subscription resources unsettled")
)

type FanoutSubscription struct {
	state *fanoutSubscriptionState
}

type FanoutSubscriptionStatus struct {
	Started           bool
	Opening           bool
	Ready             bool
	Active            bool
	Generation        uint64
	ConfirmedChannels uint32
	QueueDepth        int
	QueueCapacity     int
	Failure           string
}

type FanoutSignal struct {
	state       *fanoutSubscriptionState
	description FanoutSignalDescription
}

type FanoutSignalDescription struct {
	Generation uint64
	Bucket     uint32
	Receipt    bool
	Payload    string
}

type fanoutSubscriptionState struct {
	mu             sync.Mutex
	plan           *fanoutSubscriptionPlanState
	status         FanoutSubscriptionStatus
	invalid        bool
	bad            chan struct{}
	opened         chan struct{}
	done           chan struct{}
	queue          chan FanoutSignalDescription
	lanes          []*fanoutSubscriptionLane
	readers        sync.WaitGroup
	cleanupRunning bool
	cleanupDone    chan struct{}
	finished       bool
	owned          bool
}

// NewSubscription 业务作用：为冻结计划准备一次性、有界且独占profile的实际订阅域，准备本身不访问Redis。
// 参数说明: 无。
// 返回：最多64桶、队列容量max(64,4*桶数)的私有会话；更大布局仍可生成纯计划，但本入口拒绝。尚未产生ACK或当前代次。
func (p *FanoutSubscriptionPlan) NewSubscription() (*FanoutSubscription, error) {
	if p == nil || p.state == nil || p.state.description.BucketCount > MaxFanoutSubscriptionBuckets {
		return nil, ErrFanoutSubscriptionPlan
	}
	capacity := max(64, int(p.state.description.BucketCount)*4)
	return &FanoutSubscription{state: &fanoutSubscriptionState{
		plan:   p.state,
		bad:    make(chan struct{}),
		opened: make(chan struct{}),
		done:   make(chan struct{}),
		queue:  make(chan FanoutSignalDescription, capacity),
		status: FanoutSubscriptionStatus{QueueCapacity: capacity},
	}}, nil
}

// Open 业务作用：独占原profile的订阅责任，全部固定桶逐频道真实确认后才发布当前代次。
// 参数说明：
// - ctx：存活且剩余不超过30秒的初始化期限，不作为成功订阅后的生命周期期限。
// 返回：全部准确ACK且未失效时成功；重复打开、资源占用、Source忙或任一连接失败均拒绝。失败清理仍可在返回后继续，须用Close及Wait确认真实退出。
func (p *FanoutSubscription) Open(ctx context.Context) (err error) {
	if p == nil || p.state == nil {
		return ErrFanoutSubscription
	}
	if layoutCallContext(ctx) != nil {
		return ErrLayoutContext
	}
	s := p.state
	s.mu.Lock()
	if s.status.Started || s.invalid {
		s.mu.Unlock()
		return ErrFanoutSubscription
	}
	s.status.Started, s.status.Opening, s.status.Active = true, true, true
	s.mu.Unlock()
	defer func() {
		if recover() != nil {
			err = ErrFanoutSubscriptionUnavailable
		}
		s.mu.Lock()
		ready := s.status.Ready
		s.status.Opening = false
		close(s.opened)
		s.mu.Unlock()
		// 初始化未完整返回也不能遗留开放入口；Goexit和回调异常同样保留资源清理责任。
		if !ready {
			s.invalidate("opening")
		}
	}()
	profile := s.plan.profile
	profile.maintenanceMu.Lock()
	// 原连接尚未真实关闭时不允许新域重叠；代次耗尽后也不能回绕成旧权威。
	if profile.fanoutSubscription != nil || profile.fanoutSubscriptionGeneration == math.MaxUint64 {
		profile.maintenanceMu.Unlock()
		return ErrFanoutSubscription
	}
	profile.fanoutSubscriptionGeneration++
	s.mu.Lock()
	s.owned = true
	s.status.Generation = profile.fanoutSubscriptionGeneration
	profile.fanoutSubscription = s
	s.mu.Unlock()
	profile.maintenanceMu.Unlock()
	select {
	case profile.layout.source.slots <- struct{}{}:
		defer func() {
			<-profile.layout.source.slots
		}()
	default:
		return ErrSourceBusy
	}
	for bucket := uint32(0); bucket < s.plan.description.BucketCount; bucket++ {
		if ctx.Err() != nil || !s.live() {
			return ErrFanoutSubscriptionUnavailable
		}
		lane, e := s.openLane(ctx, bucket)
		if e != nil {
			return e
		}
		s.readers.Add(2)
		go lane.read()
		go lane.heartbeat()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// ACK事实只能在同一代次仍存活时发布；取消、断线或初始化队列之外的异常均不得被迟到ACK覆盖。
	if ctx.Err() != nil || s.invalid || s.status.ConfirmedChannels != uint32(s.plan.description.ChannelCount) {
		return ErrFanoutSubscriptionUnavailable
	}
	s.status.Ready = true
	for _, lane := range s.lanes {
		lane.mu.Lock()
		valid := time.Now().Before(lane.validUntil)
		lane.mu.Unlock()
		if !valid {
			s.status.Ready = false
			return ErrFanoutSubscriptionUnavailable
		}
	}
	return nil
}

// Status 业务作用：观察会话当前就绪和真实资源责任，不将历史确认频道数当作可用资格。
// 参数说明: 无。
// 返回：独立标量快照；空会话拒绝，Active在所有拥有资源真实退出前保持true。
func (p *FanoutSubscription) Status() (FanoutSubscriptionStatus, error) {
	if p == nil || p.state == nil {
		return FanoutSubscriptionStatus{}, ErrFanoutSubscription
	}
	s := p.state
	s.ready()
	s.mu.Lock()
	defer s.mu.Unlock()
	d := s.status
	d.QueueDepth = len(s.queue)
	return d, nil
}

// Next 业务作用：只从完整确认且仍存活的会话交付有界通知提示，不授予持久任务执行权。
// 参数说明：
// - ctx：存活且剩余不超过30秒的等待期限。
// 返回：绑定原私有会话和代次的信号；未Ready、失效或等待取消拒绝。返回后仍须复验Current，已受理业务的权威另由登记及任务租约决定。
func (p *FanoutSubscription) Next(ctx context.Context) (*FanoutSignal, error) {
	if p == nil || p.state == nil {
		return nil, ErrFanoutSubscription
	}
	if layoutCallContext(ctx) != nil {
		return nil, ErrLayoutContext
	}
	return p.state.nextSignal(ctx, nil)
}

// nextSignal 业务作用：在原会话上等待提示或主控复验时点，保留已经取出的同代次提示。
// 参数说明：
// - ctx：调用方用于撤销实际读取的上下文。
// - poll：内部主控的复验时点，显式读取时为空。
// 返回：仍属于当前代次的提示；会话失效或调用取消时拒绝，轮询到期只结束尚未取到提示的等待。
func (s *fanoutSubscriptionState) nextSignal(ctx context.Context, poll <-chan time.Time) (*FanoutSignal, error) {
	if !s.ready() {
		return nil, ErrFanoutSubscriptionUnavailable
	}
	select {
	case <-ctx.Done():
		return nil, ErrLayoutContext
	case <-poll:
		// 主控的轮询只用于重新复验权威，到期与队列交接并发时不能撤销已经取得的提示。
		return nil, ErrLayoutContext
	case <-s.bad:
		return nil, ErrFanoutSubscriptionUnavailable
	case d := <-s.queue:
		if !s.ready() {
			return nil, ErrFanoutSubscriptionUnavailable
		}
		s.mu.Lock()
		current := s.status.Ready && d.Generation == s.status.Generation && ctx.Err() == nil
		s.mu.Unlock()
		if !current {
			return nil, ErrFanoutSubscriptionUnavailable
		}
		return &FanoutSignal{
			state:       s,
			description: d,
		}, nil
	}
}

// Close 业务作用：先撤销整个代次，再等待独立连接、读取、心跳及初始化责任真正结束。
// 参数说明：
// - ctx：存活且剩余不超过30秒的等待期限。
// 返回：所有资源确实关闭才成功；等待期限不足或底层关闭不确定时拒绝，原profile仍被占用，后续可再次Close重试精确原连接。
func (p *FanoutSubscription) Close(ctx context.Context) error {
	if p == nil || p.state == nil {
		return ErrFanoutSubscription
	}
	if layoutCallContext(ctx) != nil {
		return ErrLayoutContext
	}
	p.state.invalidate("closed")
	return p.Wait(ctx)
}

// Wait 业务作用：等待本会话拥有资源的真实退出，不因调用方超时释放profile或恢复Ready。
// 参数说明：
// - ctx：存活且剩余不超过30秒的等待期限。
// 返回：未开始且未关闭的纯会话或已完整退出时成功；资源未定且当前无清理运行返回固定清理错误，等待取消返回ErrLayoutContext。
func (p *FanoutSubscription) Wait(ctx context.Context) error {
	if p == nil || p.state == nil {
		return ErrFanoutSubscription
	}
	if layoutCallContext(ctx) != nil {
		return ErrLayoutContext
	}
	s := p.state
	s.mu.Lock()
	started, invalid, running, finished := s.status.Started, s.invalid, s.cleanupRunning, s.finished
	s.mu.Unlock()
	if finished || !started && !invalid {
		return nil
	}
	if invalid && !running {
		return ErrFanoutSubscriptionCleanup
	}
	select {
	case <-ctx.Done():
		return ErrLayoutContext
	case <-s.done:
		return nil
	}
}

// Description 业务作用：显式查看收到的有界信号内容，描述本身不维持订阅或业务资格。
// 参数说明: 无。
// 返回：独立标量快照；JSON等外部材料不能构造有效私有信号。
func (p *FanoutSignal) Description() (FanoutSignalDescription, error) {
	if p == nil || p.state == nil {
		return FanoutSignalDescription{}, ErrFanoutSubscription
	}
	return p.description, nil
}

// Current 业务作用：在业务入口复验信号所属订阅代次仍完整就绪，不把旧排队提示当作新输入。
// 参数说明: 无。
// 返回：本次瞬时检查属于原会话当前代次时true；不证明节点登记、任务状态或租约，不能独立授业务写权。
func (p *FanoutSignal) Current() bool {
	if p == nil || p.state == nil {
		return false
	}
	return p.state.ready()
}

// String 业务作用：默认展示不展开来源、身份、频道及接收内容。
// 参数说明: 无。
// 返回：固定类别字符串。
func (p FanoutSubscription) String() string {
	return "job.FanoutSubscription"
}

// GoString 业务作用：详细格式化不展开私有连接状态。
// 参数说明: 无。
// 返回：固定类别字符串。
func (p FanoutSubscription) GoString() string {
	return p.String()
}

// LogValue 业务作用：结构日志不隐式记录部署与连接材料。
// 参数说明: 无。
// 返回：固定类别属性。
func (p FanoutSubscription) LogValue() slog.Value {
	return slog.StringValue(p.String())
}

// String 业务作用：默认展示不展开收到的通知或回执。
// 参数说明: 无。
// 返回：固定信号类别。
func (p FanoutSignal) String() string {
	return "job.FanoutSignal"
}

// GoString 业务作用：详细格式化仍不隐式交付信号内容。
// 参数说明: 无。
// 返回：固定信号类别。
func (p FanoutSignal) GoString() string {
	return p.String()
}

// LogValue 业务作用：结构日志不泄露队列收到的业务标识。
// 参数说明: 无。
// 返回：固定信号类别属性。
func (p FanoutSignal) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
