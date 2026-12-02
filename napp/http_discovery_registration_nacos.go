package napp

import (
	"context"
	"errors"
	"maps"
	"math"
	"net/netip"
	"sync/atomic"
	"time"

	"nasa/nabase/httpclient"
	"nasa/nanacos"
)

var (
	ErrNacosHTTPRegistration         = errors.New("napp: invalid managed Nacos HTTP registration")
	ErrNacosHTTPRegistrationStartup  = errors.New("napp: Nacos HTTP registration startup not confirmed")
	ErrNacosHTTPRegistrationTask     = errors.New("napp: Nacos HTTP registration supervision interrupted")
	ErrNacosHTTPRegistrationResidual = errors.New("napp: earlier Nacos HTTP registration write may remain")
)

// NacosHTTPRegistrationOptions 绑定实际 HTTP 监听、同代资格以及 Nacos 实例属性。
type NacosHTTPRegistrationOptions struct {
	Name                      string
	ListenerOwner             string
	DiscoveryEligibilityOwner string
	Registration              string
	Service                   string
	AdvertiseIP               netip.Addr
	AdvertisePort             uint16
	Metadata                  map[string]string
	Weight                    float64
	Persistent                bool
	MonitorInterval           time.Duration
	MonitorTimeout            time.Duration
	ObservationGrace          time.Duration
	DeregisterTimeout         time.Duration
	RenewalInterval           time.Duration

	exactWeight       bool
	expectedReadiness *DiscoveryRegistrationReadiness
}

type nacosRegistrationOwner struct {
	options NacosHTTPRegistrationOptions
	errors  nacosRegistrationErrors
	client  *nanacos.Client
	app     atomic.Pointer[Application]
	live    atomic.Pointer[nacosRegistrationRun]
}

type nacosRegistrationErrors struct {
	invalid error
	startup error
	task    error
	residue error
}

type nacosRegistrationRun struct {
	source  *DiscoveryEligibility
	signals *discoveryRegistrationSignals
	member  *nanacos.OwnedRegistration
	listen  func(func() error) error
	life    context.Context
	cancel  context.CancelFunc
	started atomic.Bool
	done    chan struct{}

	issued           bool
	registered       bool
	withdrawing      bool
	blocked          bool
	suspended        bool
	unsettled        bool
	renewUnconfirmed bool
	startupReady     bool
	nextRenewal      time.Time
}

// NewNacosHTTPRegistrationComponent 业务作用：在真实 HTTP 开放后用独占 owner 发布并维护同一 Nacos 注册。
// 参数说明：
// - client：宿主拥有的固定 Nacos 命名权威，须具有同一作用域的管理读取权限。
// - options：原监听、资格、实例属性及维护期限。
// 返回：可加入同一应用的组件。无效或不完整配置在访问 Nacos 前拒绝。
func NewNacosHTTPRegistrationComponent(client *nanacos.Client, options NacosHTTPRegistrationOptions) (Component, error) {
	if options.Name == "" {
		options.Name = "nacos-http:" + options.Registration
	}
	if client == nil || !validResourceName(options.Name) || !validResourceName(options.ListenerOwner) ||
		!validResourceName(options.DiscoveryEligibilityOwner) || options.Name == options.ListenerOwner ||
		options.Name == options.DiscoveryEligibilityOwner || options.ListenerOwner == options.DiscoveryEligibilityOwner ||
		!validDiscoveryEligibilityName(options.Registration) || options.Service == "" ||
		options.Weight < 0 || math.IsNaN(options.Weight) || math.IsInf(options.Weight, 0) {
		return Component{}, ErrNacosHTTPRegistration
	}
	if options.AdvertiseIP.IsValid() {
		options.AdvertiseIP = options.AdvertiseIP.Unmap()
		if options.AdvertiseIP.IsUnspecified() || options.AdvertiseIP.IsMulticast() || options.AdvertiseIP.Zone() != "" {
			return Component{}, ErrNacosHTTPRegistration
		}
	}
	if !freezeNacosHTTPRegistrationTiming(&options) {
		return Component{}, ErrNacosHTTPRegistration
	}
	options.Metadata = maps.Clone(options.Metadata)
	owner := &nacosRegistrationOwner{
		options: options,
		client:  client,
		errors: nacosRegistrationErrors{
			invalid: ErrNacosHTTPRegistration,
			startup: ErrNacosHTTPRegistrationStartup,
			task:    ErrNacosHTTPRegistrationTask,
			residue: ErrNacosHTTPRegistrationResidual,
		},
	}
	return Component{
		Name:          options.Name,
		Dependencies:  []string{options.ListenerOwner, options.DiscoveryEligibilityOwner},
		Prepare:       owner.prepareHTTP,
		Start:         owner.start,
		StopAdmission: owner.stop,
		Drain:         owner.drain,
		discoveryBinding: &discoveryRegistrationBinding{
			name:        options.Registration,
			listener:    options.ListenerOwner,
			eligibility: options.DiscoveryEligibilityOwner,
		},
	}, nil
}

// freezeNacosHTTPRegistrationTiming 业务作用：固定外部观察、原租约心跳和停机注销的实际预算。
// 参数说明：
// - options：构造时独占的选项副本，原零值采用 Nacos 的维护缺省。
// 返回：期限可执行且证据有效窗覆盖至少一轮原观察时为 true。
func freezeNacosHTTPRegistrationTiming(options *NacosHTTPRegistrationOptions) bool {
	if options.Persistent && options.RenewalInterval != 0 {
		return false
	}
	values := []*time.Duration{
		&options.MonitorInterval, &options.MonitorTimeout, &options.ObservationGrace, &options.DeregisterTimeout,
	}
	maximum := 24 * time.Hour
	for index, fallback := range [...]time.Duration{5 * time.Second, 3 * time.Second, 15 * time.Second, 3 * time.Second} {
		if *values[index] == 0 {
			*values[index] = fallback
		}
		if *values[index] < time.Millisecond || *values[index] > maximum || *values[index]%time.Millisecond != 0 {
			return false
		}
	}
	if !options.Persistent {
		if options.RenewalInterval == 0 {
			options.RenewalInterval = 5 * time.Second
		}
		if options.RenewalInterval < time.Millisecond || options.RenewalInterval > time.Minute || options.RenewalInterval%time.Millisecond != 0 {
			return false
		}
	}
	return options.ObservationGrace > options.MonitorInterval+options.MonitorTimeout
}

// prepareHTTP 业务作用：绑定同一应用持有的监听和资格目录，避免复制的组件夺取原注册所有权。
// 参数说明：
// - ctx：当前启动准备期限。
// - scope：原组件的直接依赖作用域。
// 返回：准备后持有尚未发布的实例。重复描述和错配来源拒绝。
func (owner *nacosRegistrationOwner) prepareHTTP(ctx context.Context, scope *Scope) error {
	if ctx == nil || !validResourceScope(scope) || scope.directory.application == nil {
		return ErrNacosHTTPRegistration
	}
	if !owner.app.CompareAndSwap(nil, scope.directory.application) {
		// 同一个组件描述只能由取得实际依赖的原应用启动和收尾。
		return ErrResourceRegistrationClosed
	}
	options := owner.options
	return useHTTPRegistrationTarget(ctx, scope, options.ListenerOwner, options.DiscoveryEligibilityOwner,
		false, ErrNacosHTTPRegistration, owner.bindHTTP)
}

// bindHTTP 业务作用：从真实监听冻结物理端点，并在开闸前拒绝重复的 Nacos 写入身份。
// 参数说明：
// - listener：同一应用绑定的实际监听。
// - source：同一应用对目标声明的冻结资格。
// 返回：成功绑定时初始化唯一监督任务的输入，不访问 Nacos。
func (owner *nacosRegistrationOwner) bindHTTP(listener *httpServerInfo, source *DiscoveryEligibility) error {
	options := owner.options
	address := discoveryAdvertisedAddress(listener.address, options.AdvertiseIP, options.AdvertisePort)
	return owner.bindEndpoint(address, options.Metadata, source, nil)
}

// bindEndpoint 业务作用：封存已绑定应用端点和原资格目录，共用唯一 Nacos 实例与远端清理责任。
// 参数说明：
// - address：从实际绑定端口确定的最终公告地址。
// - metadata：原实例属性及已冻结的协议元数据。
// - source：同一应用的本地注册资格。
// - listen：需要在提交点复验物理传输状态时使用的原监听门禁。
// 返回：完成跨本地逻辑目标的物理身份排他检查后绑定；未发起远端操作。
func (owner *nacosRegistrationOwner) bindEndpoint(address netip.AddrPort, metadata map[string]string, source *DiscoveryEligibility, listen func(func() error) error) error {
	options := owner.options
	signals := source.managed[options.Registration]
	if signals == nil || options.expectedReadiness != nil && signals.policy != *options.expectedReadiness {
		// 同一资格目录必须持有原目标和就绪策略，不能借其它目标或放宽策略绕过确认。
		return owner.errors.invalid
	}
	member, err := owner.client.NewOwnedRegistration(nanacos.OwnedRegistrationOptions{
		Service: options.Service,
		Instance: nanacos.Registration{
			Address:  address,
			Metadata: metadata,
			Weight:   options.Weight,
		},
		Persistent:  options.Persistent,
		ExactWeight: options.exactWeight,
	})
	if err != nil {
		return errors.Join(owner.errors.invalid, err)
	}
	if !signals.claimed.CompareAndSwap(false, true) {
		// 同一目标的就绪证据和网络动作只由一个任务发布。
		return owner.errors.invalid
	}
	if _, duplicate := source.app.registrationKeys.LoadOrStore(member.Key(), struct{}{}); duplicate {
		// 同服务的端点写入跨集群，两个逻辑注册也不能授权同一物理键。
		return owner.errors.invalid
	}
	life, cancel := context.WithCancel(context.Background())
	owner.live.Store(&nacosRegistrationRun{
		source:  source,
		signals: signals,
		member:  member,
		listen:  listen,
		life:    life,
		cancel:  cancel,
		done:    make(chan struct{}),
	})
	return nil
}

// start 业务作用：创建唯一注册监督，并冻结首次必需远端确认的截止时间。
// 参数说明：
// - ctx：原应用启动期限。
// 返回：监督任务已登记时成功，取消或缺少独占身份时拒绝。
func (owner *nacosRegistrationOwner) start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	live := owner.live.Load()
	if live == nil {
		return owner.errors.invalid
	}
	deadline, bounded := ctx.Deadline()
	if !bounded {
		deadline = time.Now().Add(30 * time.Second)
	}
	live.started.Store(true)
	go owner.run(live, deadline)
	return nil
}

// run 业务作用：只在同一应用开闸后维护 Nacos 注册，实际退出后向应用交还排干责任。
// 参数说明：
// - live：独占原外部身份和生命周期的监督状态。
// - startupDeadline：首次必需确认的原截止时间。
// 返回：有界的单任务实际退出通知。异常退出先关闭应用业务准入。
func (owner *nacosRegistrationOwner) run(live *nacosRegistrationRun, startupDeadline time.Time) {
	app := live.source.app
	completed := false
	defer func() {
		defer close(live.done)
		if !completed {
			_ = recover()
			// 监督异常不能留下仍开放的新请求，已发生的写入继续由原组件排干。
			app.Fail(owner.errors.task)
		}
	}()
	select {
	case <-live.life.Done():
		completed = true
		return
	case <-app.gate.listening:
	}
	err := owner.maintain(live, startupDeadline)
	completed = true
	if err != nil && live.life.Err() == nil {
		app.Fail(err)
	}
}

// maintain 业务作用：用同一任务串行完成真实读取、注册、心跳和本地失权摘流。
// 参数说明：
// - live：当前被监督的不可变外部身份和单任务状态。
// - startupDeadline：原启动确认的截止时间。
// 返回：停机完成或首次必需健康超时，网络暂不可用由同一监督按期复验。
func (owner *nacosRegistrationOwner) maintain(live *nacosRegistrationRun, startupDeadline time.Time) error {
	options := owner.options
	interval := options.MonitorInterval
	if options.RenewalInterval != 0 {
		interval = min(interval, options.RenewalInterval)
	}
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-live.life.Done():
			return nil
		case <-timer.C:
		}
		started := time.Now()
		pendingStartup := live.signals.startup.registry != nil && !live.startupReady
		deadline := started.Add(options.MonitorTimeout)
		if pendingStartup {
			if !started.Before(startupDeadline) {
				return owner.errors.startup
			}
			if startupDeadline.Before(deadline) {
				deadline = startupDeadline
			}
		}
		ctx, cancel := context.WithDeadline(live.life, deadline)
		err := owner.observe(live, ctx, started)
		cancel()
		if err != nil {
			return err
		}
		delay := interval
		if pendingStartup && !live.startupReady {
			delay = min(delay, time.Until(startupDeadline))
		}
		timer.Reset(delay)
	}
}

// observe 业务作用：维持已确认的原注册，按同一资格和远端管理证据决定心跳、就绪及摘流。
// 参数说明：
// - live：当前监督唯一拥有的发出、确认和清理状态。
// - ctx：本轮真实读写的共同期限。
// - started：本轮单调起始时刻，用于约束证据有效期。
// 返回：观察事实发布成功时为 nil。无完整证据时沿用有界原状态或撤销接流资格。
func (owner *nacosRegistrationOwner) observe(live *nacosRegistrationRun, ctx context.Context, started time.Time) error {
	options := owner.options
	if live.withdrawing || !live.qualified(options.Registration) {
		// 本地先关闭接流证据，然后按原身份摘流；未确认注销不能被新的本地健康跳过。
		if err := live.signals.observation.Observe(DependencyNotReady, ReadinessUnavailable); err != nil {
			return err
		}
		if !live.registered && !live.withdrawing {
			return nil
		}
		live.withdrawing = true
		budget, cancel := context.WithTimeout(live.life, options.DeregisterTimeout)
		err := live.member.Deregister(budget)
		cancel()
		if err == nil {
			live.withdrawing = false
			live.registered = false
			live.issued = live.unsettled
			live.blocked = live.blocked || live.unsettled
			live.suspended = false
			live.nextRenewal = time.Time{}
		}
		return nil
	}
	if !live.registered {
		if live.blocked {
			// 运维撤权和未决写入不能因为本地健康恢复而授予另一轮首次注册。
			return nil
		}
		err := live.member.Register(ctx, owner.admission(live, func() {
			live.issued = true
		}))
		if err != nil {
			if errors.Is(err, nanacos.ErrRegistrationUnknown) {
				live.blocked = true
				live.unsettled = true
			} else {
				live.issued = false
			}
			return nil
		}
		live.registered = true
		live.nextRenewal = started.Add(options.RenewalInterval)
	}
	if options.RenewalInterval != 0 && !live.suspended && !started.Before(live.nextRenewal) {
		sent := false
		live.nextRenewal = started.Add(options.RenewalInterval)
		err := live.member.Renew(ctx, owner.admission(live, func() {
			sent = true
		}))
		switch {
		case err == nil:
			live.renewUnconfirmed = false
		case errors.Is(err, nanacos.ErrInstanceMissing), errors.Is(err, nanacos.ErrServiceMissing), errors.Is(err, nanacos.ErrRegistrationIneligible):
			// 删除和禁用只留下继续观察的权限，无法重新注册或继续发送心跳。
			live.blocked = true
			live.suspended = true
			return live.signals.observation.Observe(DependencyNotReady, ReadinessUnavailable)
		case errors.Is(err, nanacos.ErrRegistrationConflict), errors.Is(err, nanacos.ErrAuthentication):
			live.suspended = true
			return live.signals.observation.Observe(DependencyNotReady, ReadinessUnavailable)
		case sent:
			// 同一临时实例可以用下一次心跳协调，但旧请求可能迟到，不能用回复清除收尾限制。
			live.renewUnconfirmed = true
			live.unsettled = true
			return live.signals.observation.Observe(DependencyNotReady, ReadinessUnavailable)
		default:
			return nil
		}
	}
	if live.renewUnconfirmed && !live.suspended {
		return nil
	}
	return owner.inspect(live, ctx, started)
}

// admission 业务作用：在真实请求移交时复验原接流资格，并同步记录实际发出的写入。
// 参数说明：
// - live：和本应用原资格绑定的独占监督。
// - onSubmit：只在本次操作真正获准移交后记录监督状态。
// 返回：原 HTTP 传输可调用的一次性门禁，无当前资格时不会移交。
func (owner *nacosRegistrationOwner) admission(live *nacosRegistrationRun, onSubmit func()) httpclient.ExternalAdmission {
	return func(ctx context.Context, submit func() error) error {
		return live.admit(owner.options.Registration, func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := submit(); err != nil {
				return err
			}
			onSubmit()
			return nil
		})
	}
}

// admit 业务作用：在同一应用的权威保护范围内复验可选物理监听门禁，再移交外部动作。
// 参数说明：
// - registration：原资格目录中的固定注册目标。
// - submit：不等待网络的本地移交动作。
// 返回：应用及原监听在保护范围内均可接流时交付一次提交，失权时拒绝。
func (live *nacosRegistrationRun) admit(registration string, submit func() error) error {
	return live.source.admit(registration, func() error {
		if live.listen != nil {
			// 实际 gRPC 监听结束或 TLS 到期可先于应用总门禁，必须共同复验。
			return live.listen(submit)
		}
		return submit()
	})
}

// qualified 业务作用：观察当前本地接流事实，供远端维护和就绪证据判定。
// 参数说明：
// - registration：正在由本任务维护的固定目标。
// 返回：当前可以通过应用和实际监听门禁时为 true，不提出新的写入。
func (live *nacosRegistrationRun) qualified(registration string) bool {
	return live.admit(registration, func() error {
		return nil
	}) == nil
}

// inspect 业务作用：用独立管理证据维持原注册的启动确认和有限运行期有效性。
// 参数说明：
// - live：持有原实例与就绪观察权的单任务状态。
// - ctx：当前实际管理查询的原期限。
// - started：本轮开始时间，用于限制新证据有效期。
// 返回：只在确认原归属健康、本地资格仍有效时发布新的就绪事实。直接撤权立即生效。
func (owner *nacosRegistrationOwner) inspect(live *nacosRegistrationRun, ctx context.Context, started time.Time) error {
	evidence, err := live.member.Inspect(ctx)
	if live.life.Err() != nil {
		return nil
	}
	if err != nil {
		if errors.Is(err, nanacos.ErrRegistrationConflict) || errors.Is(err, nanacos.ErrAuthentication) {
			// 授权或归属失效时，上一轮健康证据不能继续开放业务。
			live.suspended = true
			return live.signals.observation.Observe(DependencyNotReady, ReadinessUnavailable)
		}
		return nil
	}
	live.suspended = evidence == nanacos.RegistrationDisabled || evidence == nanacos.RegistrationMissing
	live.blocked = live.blocked || live.suspended
	if evidence != nanacos.RegistrationHealthy || !live.qualified(owner.options.Registration) {
		return live.signals.observation.Observe(DependencyNotReady, ReadinessUnavailable)
	}
	if ctx.Err() != nil || live.renewUnconfirmed {
		return nil
	}
	// 仅同一实例重新取得健康证据时解除管理端阻断，并用原 observation window 发布新事实。
	live.blocked = false
	if err := live.signals.observeRemoteReady(started.Add(owner.options.ObservationGrace)); err != nil {
		return err
	}
	if !live.startupReady && live.signals.startup.registry != nil {
		if err := live.signals.confirmStartup(); err != nil {
			return err
		}
		live.startupReady = true
	}
	return nil
}

// stop 业务作用：原应用停止后取消当前注册操作，保留真实任务和原身份的清理责任。
// 参数说明: 无。
// 返回：通知已绑定任务停止，实际传输完成由排干等待。
func (owner *nacosRegistrationOwner) stop() {
	if app := owner.app.Load(); app != nil {
		select {
		case <-app.Stopping():
			if live := owner.live.Load(); live != nil {
				live.cancel()
			}
		default:
		}
	}
}

// drain 业务作用：在实际监督退出后摘除原实例并保留可能晚到的写入事实。
// 参数说明：
// - ctx：应用停止的剩余预算。
// 返回：无本地在途操作且摘流已应答时释放依赖。远端失败保留原清理责任，旧应答未知登记为可观察错误。
func (owner *nacosRegistrationOwner) drain(ctx context.Context) error {
	live := owner.live.Load()
	if live == nil {
		return nil
	}
	app := live.source.app
	select {
	case <-app.Stopping():
	default:
		return nil
	}
	owner.stop()
	if live.started.Load() {
		if err := waitHTTPCompletion(ctx, live.done); err != nil {
			return err
		}
	}
	if !live.issued {
		return nil
	}
	budget, cancel := context.WithTimeout(ctx, owner.options.DeregisterTimeout)
	defer cancel()
	// 先确保监督不再写入，再用原 owner 核对和删除。相反方向的旧未决请求可能仍影响远端。
	if err := live.member.Deregister(budget); err != nil {
		return err
	}
	if live.unsettled {
		app.observeFailureHistory(app.recordFailure(owner.errors.residue))
	}
	live.issued = false
	return nil
}
