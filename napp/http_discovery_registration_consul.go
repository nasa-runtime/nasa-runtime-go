package napp

import (
	"context"
	"errors"
	"maps"
	"net"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"nasa/internal/nawebscope"
	"nasa/nabase/httpclient"
	consul "nasa/nadisc-consul"
)

var (
	ErrConsulHTTPRegistration        = errors.New("napp: invalid managed Consul HTTP registration")
	ErrConsulHTTPRegistrationStartup = errors.New("napp: Consul HTTP registration startup not confirmed")
	ErrConsulHTTPRegistrationTask    = errors.New("napp: Consul HTTP registration supervision interrupted")
)

// ConsulHTTPRegistrationOptions 绑定真实监听和同一应用内声明的 Consul 注册目标。
type ConsulHTTPRegistrationOptions struct {
	Name                      string
	ListenerOwner             string
	DiscoveryEligibilityOwner string
	Registration              string
	Service                   string
	AdvertiseIP               netip.Addr
	AdvertisePort             uint16
	Metadata                  map[string]string
	ProbeHost                 string
	ProbeURL                  string
	ProbeInterval             time.Duration
	ProbeTimeout              time.Duration
	TTL                       time.Duration
	ReportInterval            time.Duration
	MonitorInterval           time.Duration
	MonitorTimeout            time.Duration
	ObservationGrace          time.Duration
	DeregisterTimeout         time.Duration

	expectedReadiness *DiscoveryRegistrationReadiness
}

type consulHTTPRegistrationOwner struct {
	options   ConsulHTTPRegistrationOptions
	agent     *consul.Agent
	openAgent func(context.Context) (*consul.Agent, error)
	catalog   *consul.Provider
	app       atomic.Pointer[Application]
	live      atomic.Pointer[consulHTTPRegistrationRuntime]
}

type consulHTTPRegistrationRuntime struct {
	source     *DiscoveryEligibility
	signals    *discoveryRegistrationSignals
	member     *consul.Registration
	openMember func(context.Context) (*consul.Registration, error)
	life       context.Context
	cancel     context.CancelFunc
	started    atomic.Bool
	done       chan struct{}

	issued           bool
	acknowledged     bool
	confirmed        bool
	blocked          bool
	withdrawing      bool
	startupReady     bool
	nextReport       time.Time
	passUntil        time.Time
	unsettledRenewal bool
}

// NewConsulHTTPRegistrationComponent 为实际 HTTP 监听冻结 Consul 注册职责。
//
// 业务作用：只有已声明的本地目标能够在本监听开放后发布，远端确认及注销使用同一原 agent 和服务目录。
// 参数说明:
//   - agent：经宿主验证的 Consul 写入 agent。
//   - catalog：用于回查同一注册身份的独立一致目录。
//   - options：固定依赖、注册身份、可达地址及维护预算。
//
// 返回：拥有注册监督及注销责任的应用组件；声明非法时不调用 agent。
func NewConsulHTTPRegistrationComponent(agent *consul.Agent, catalog *consul.Provider, options ConsulHTTPRegistrationOptions) (Component, error) {
	return newConsulHTTPRegistrationComponent(agent, nil, catalog, options)
}

// newConsulHTTPRegistrationComponent 业务作用：统一冻结借入或由本代运行时取得的 Consul 注册。
// 参数说明：
// - agent：已核对节点身份的原 agent。
// - openAgent：统一运行时在首次注册之前核对原写入节点的操作。
// - catalog：同一注册使用的一致性目录。
// - options：已声明的监听、注册及监督策略。
// 返回：在外部写入前固定本地责任的组件，缺少写入来源或绑定非法时拒绝。
func newConsulHTTPRegistrationComponent(agent *consul.Agent, openAgent func(context.Context) (*consul.Agent, error), catalog *consul.Provider, options ConsulHTTPRegistrationOptions) (Component, error) {
	if options.Name == "" {
		options.Name = "consul-http:" + options.Registration
	}
	if !validResourceName(options.Name) || !validResourceName(options.ListenerOwner) || !validResourceName(options.DiscoveryEligibilityOwner) ||
		options.Name == options.ListenerOwner || options.Name == options.DiscoveryEligibilityOwner || options.ListenerOwner == options.DiscoveryEligibilityOwner ||
		!validDiscoveryEligibilityName(options.Registration) || (agent == nil && openAgent == nil) || catalog == nil || !slices.Contains(catalog.Services(), options.Service) {
		return Component{}, ErrConsulHTTPRegistration
	}
	if options.ProbeHost != "" && (!validHTTPServerHost(options.ProbeHost) || options.ProbeURL != "") {
		return Component{}, ErrConsulHTTPRegistration
	}
	if options.ProbeURL != "" {
		if _, valid := parseConsulHTTPProbeURL(options.ProbeURL); !valid {
			return Component{}, ErrConsulHTTPRegistration
		}
	}
	if options.AdvertiseIP.IsValid() {
		options.AdvertiseIP = options.AdvertiseIP.Unmap()
		if options.AdvertiseIP.IsUnspecified() || options.AdvertiseIP.IsMulticast() || options.AdvertiseIP.Zone() != "" {
			return Component{}, ErrConsulHTTPRegistration
		}
	}
	if !freezeConsulHTTPRegistrationTiming(&options) {
		return Component{}, ErrConsulHTTPRegistration
	}
	options.Metadata = maps.Clone(options.Metadata)
	owner := &consulHTTPRegistrationOwner{
		options:   options,
		agent:     agent,
		openAgent: openAgent,
		catalog:   catalog,
	}
	return Component{
		Name:          options.Name,
		Dependencies:  []string{options.ListenerOwner, options.DiscoveryEligibilityOwner},
		Prepare:       owner.prepare,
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

// freezeConsulHTTPRegistrationTiming 固定独立探针、外部复验和注销的期限。
//
// 业务作用：前一轮未完成时不堆叠另一轮；远端短暂不可达时原健康证据也会在有界时间内失效。
// 参数说明:
//   - options：构造阶段独占的声明副本，零字段填入固定缺省。
//
// 返回：时间域均可被当前运输实际执行时为 true。
func freezeConsulHTTPRegistrationTiming(options *ConsulHTTPRegistrationOptions) bool {
	if options.TTL != 0 || options.ReportInterval != 0 {
		if options.ProbeURL != "" || options.ProbeHost != "" || options.ProbeInterval != 0 || options.ProbeTimeout != 0 {
			return false
		}
		if options.TTL == 0 {
			options.TTL = 30 * time.Second
		}
		if options.ReportInterval == 0 {
			options.ReportInterval = 5 * time.Second
		}
	}
	values := []*time.Duration{
		&options.MonitorInterval, &options.MonitorTimeout, &options.ObservationGrace, &options.DeregisterTimeout,
	}
	maximum := [...]time.Duration{24 * time.Hour, time.Hour, 24 * time.Hour, 24 * time.Hour}
	for index, fallback := range [...]time.Duration{time.Second, 3 * time.Second, 15 * time.Second, 3 * time.Second} {
		if *values[index] == 0 {
			*values[index] = fallback
		}
		if *values[index] < time.Millisecond || *values[index]%time.Millisecond != 0 || *values[index] > maximum[index] {
			return false
		}
	}
	if options.ObservationGrace <= options.MonitorInterval+options.MonitorTimeout {
		return false
	}
	if options.TTL != 0 {
		// TTL 还需覆盖一轮原请求与 Consul 所需的最小余量，避免正常调度耗尽检查寿命。
		return options.TTL >= time.Second && options.TTL <= 24*time.Hour && options.TTL%time.Millisecond == 0 &&
			options.ReportInterval >= time.Millisecond && options.ReportInterval%time.Millisecond == 0 &&
			options.ReportInterval < options.TTL-options.MonitorTimeout-time.Second
	}
	if options.ProbeInterval == 0 {
		options.ProbeInterval = time.Second
	}
	if options.ProbeTimeout == 0 {
		options.ProbeTimeout = 500 * time.Millisecond
	}
	return options.ProbeInterval >= time.Second && options.ProbeInterval <= 24*time.Hour && options.ProbeInterval%time.Millisecond == 0 &&
		options.ProbeTimeout >= time.Millisecond && options.ProbeTimeout < options.ProbeInterval && options.ProbeTimeout%time.Millisecond == 0
}

// prepare 绑定已取得的套接字、原本地资格和同一远端身份。
//
// 业务作用：准备阶段只冻结精确目标和健康探针路径，依赖漂移或重复 owner 在任何外部写入前拒绝。
// 参数说明:
//   - ctx：以原应用启动为界的准备预算。
//   - scope：当前组件直接依赖的资源作用域。
//
// 返回：准备成功后持有尚未发布的同一注册实例。
func (owner *consulHTTPRegistrationOwner) prepare(ctx context.Context, scope *Scope) error {
	if ctx == nil || !validResourceScope(scope) || scope.directory.application == nil {
		return ErrConsulHTTPRegistration
	}
	app := scope.directory.application
	if !owner.app.CompareAndSwap(nil, app) {
		// 同一个运行描述只能在原应用持有 Consul 写入权，第二次安装不得接管原实例。
		return ErrResourceRegistrationClosed
	}
	return useHTTPRegistrationTarget(ctx, scope, owner.options.ListenerOwner, owner.options.DiscoveryEligibilityOwner,
		owner.options.TTL == 0, ErrConsulHTTPRegistration, owner.bind)
}

// bind 生成源于原监听器的唯一 Consul 实例和 HTTP 检查。
//
// 业务作用：原端口、固定目标和检查路径共用一份身份，真实外部写入前复验相同本地资格。
// 参数说明:
//   - listener：本应用已经独占绑定的监听元数据。
//   - source：该监听实际授权目录绑定的发现资格。
//
// 返回：首次取得目标观察权时发布内部运行状态；其它情况不产生网络动作。
func (owner *consulHTTPRegistrationOwner) bind(listener *httpServerInfo, source *DiscoveryEligibility) error {
	options := owner.options
	signals := source.managed[options.Registration]
	if signals == nil || options.expectedReadiness != nil && signals.policy != *options.expectedReadiness {
		// 文件注册的启动与运行条件必须由实际资格组件原样持有。
		return ErrConsulHTTPRegistration
	}
	address := discoveryAdvertisedAddress(listener.address, options.AdvertiseIP, options.AdvertisePort)
	var check *consul.HTTPHealthCheck
	if options.TTL == 0 {
		var err error
		check, err = options.makeProbe(listener, address)
		if err != nil {
			return err
		}
	}
	registration := consul.RegistrationOptions{
		ID:        options.Registration,
		Address:   address,
		Metadata:  options.Metadata,
		HTTPCheck: check,
		TTL:       options.TTL,
		AdmitWrite: func(ctx context.Context, submit func() error) error {
			return source.admit(options.Registration, func() error {
				if err := ctx.Err(); err != nil {
					return err
				}
				return submit()
			})
		},
	}
	var member *consul.Registration
	var openMember func(context.Context) (*consul.Registration, error)
	if owner.agent != nil {
		var err error
		member, err = owner.agent.NewRegistrationFor(owner.catalog, options.Service, registration)
		if err != nil {
			return ErrConsulHTTPRegistration
		}
	} else {
		// 可选注册的写入端点可能暂时不可达，记录原绑定并由监督任务在原就绪策略下重试。
		openMember = func(ctx context.Context) (*consul.Registration, error) {
			agent, err := owner.openAgent(ctx)
			if err != nil {
				return nil, err
			}
			return agent.NewRegistrationFor(owner.catalog, options.Service, registration)
		}
	}
	if !signals.claimed.CompareAndSwap(false, true) {
		// 同一注册声明只授予一个 owner 写入及发布远端健康的权限。
		return ErrConsulHTTPRegistration
	}
	life, cancel := context.WithCancel(context.Background())
	owner.live.Store(&consulHTTPRegistrationRuntime{
		source:     source,
		signals:    signals,
		member:     member,
		openMember: openMember,
		life:       life,
		cancel:     cancel,
		done:       make(chan struct{}),
	})
	return nil
}

// makeProbe 生成由当前实际监听负责的唯一 Consul HTTP 检查。
//
// 业务作用：代理可改变外部地址，检查路径必须继续由原注册目标的本地资格响应。
// 参数说明:
//   - listener：本应用原监听和上下文前缀。
//   - address：按宿主覆盖得到的实际广告端点。
//
// 返回：可直接交给同一 Consul 注册的检查；代理路径漂移时拒绝。
func (options ConsulHTTPRegistrationOptions) makeProbe(listener *httpServerInfo, address netip.AddrPort) (*consul.HTTPHealthCheck, error) {
	host := options.ProbeHost
	if host == "" {
		host = address.Addr().String()
	}
	check := url.URL{
		Scheme: "http",
		Host:   net.JoinHostPort(host, strconv.Itoa(int(listener.address.Port()))),
		Path:   nawebscope.MountedPath(listener.contextPath, httpDiscoveryEligibilityPrefix+"/"+options.Registration),
	}
	if options.ProbeURL != "" {
		explicit, valid := parseConsulHTTPProbeURL(options.ProbeURL)
		if !valid || explicit.EscapedPath() != check.EscapedPath() {
			// 显式代理地址仍须通往原监听真正拥有的注册资格路径，不能把其它成功响应当作其证据。
			return nil, ErrConsulHTTPRegistration
		}
		check = explicit
	}
	return &consul.HTTPHealthCheck{
		URL:      check.String(),
		Interval: options.ProbeInterval,
		Timeout:  options.ProbeTimeout,
	}, nil
}

// parseConsulHTTPProbeURL 解析原代理健康入口的固定 URL。
//
// 业务作用：允许显式映射原业务监听，禁止把额外 URL 材料和任意方法域夹带到探针。
// 参数说明:
//   - raw：宿主声明的绝对 HTTP 或 HTTPS 探针地址。
//
// 返回：去除歧义后可用于与原资格路径比较的地址；非法声明拒绝。
func parseConsulHTTPProbeURL(raw string) (url.URL, bool) {
	parsed, err := url.Parse(raw)
	if err != nil || len(raw) > 2048 || parsed.Hostname() == "" || parsed.User != nil || parsed.Opaque != "" ||
		parsed.RawQuery != "" || parsed.ForceQuery || strings.Contains(raw, "#") || parsed.Path == "" || parsed.RawPath != "" ||
		parsed.Scheme != "http" && parsed.Scheme != "https" {
		return url.URL{}, false
	}
	return *parsed, true
}

// start 交付原应用监督的真实远端注册任务。
//
// 业务作用：保留启动期限，等待监听实际开放后才允许首次注册写入，启动确认本身由原就绪证据控制。
// 参数说明:
//   - ctx：应用传入的原启动期限，后续任务只继承其最早截止时刻。
//
// 返回：任务已交付时为 nil，启动取消或未准备时不开始注册。
func (owner *consulHTTPRegistrationOwner) start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	live := owner.live.Load()
	if live == nil {
		return ErrConsulHTTPRegistration
	}
	deadline, bounded := ctx.Deadline()
	if !bounded {
		deadline = time.Now().Add(30 * time.Second)
	}
	live.started.Store(true)
	go owner.run(live, deadline)
	return nil
}

// run 用同一实例执行注册监督直到原应用停止。
//
// 业务作用：实际等待共享开闸，任何异常退出先触发原应用保护，保持外部注销责任由排干收取。
// 参数说明:
//   - live：本组件唯一的准备结果。
//   - startupDeadline：首次必需健康须遵守的原单调时间线。
//
// 返回：任务实际结束后发布退出通知，停止不会提前交还外部身份。
func (owner *consulHTTPRegistrationOwner) run(live *consulHTTPRegistrationRuntime, startupDeadline time.Time) {
	app := live.source.app
	completed := false
	defer func() {
		defer close(live.done)
		if !completed {
			_ = recover()
			// 未承诺正常退出时保守撤销准入，保留已发出注册的原删除责任。
			app.Fail(ErrConsulHTTPRegistrationTask)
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

// maintain 串行复验同一个已绑定远端实例。
//
// 业务作用：启动确认和运行期故障使用同一独占注册，本轮未实际结束时不调度另一轮操作。
// 参数说明:
//   - live：保存实际外部身份、证据及上轮写入事实的原运行状态。
//   - startupDeadline：首次必需确认的原预算，不随观察或失败续期。
//
// 返回：停机时为 nil；首次必需确认超期或就绪发布失效时报告固定失败。
func (owner *consulHTTPRegistrationOwner) maintain(live *consulHTTPRegistrationRuntime, startupDeadline time.Time) error {
	options := owner.options
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-live.life.Done():
			return nil
		case <-timer.C:
		}
		started := time.Now()
		deadline := started.Add(options.MonitorTimeout)
		if live.signals.startup.registry != nil && !live.startupReady {
			if !started.Before(startupDeadline) {
				return ErrConsulHTTPRegistrationStartup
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
		delay := options.MonitorInterval
		if options.ReportInterval != 0 {
			delay = min(delay, options.ReportInterval)
		}
		if live.signals.startup.registry != nil && !live.startupReady {
			delay = min(delay, time.Until(startupDeadline))
		}
		timer.Reset(delay)
	}
}

// observe 执行一次本地资格、注册或撤回及远端回查。
//
// 业务作用：只有已确认的自有撤回能重开同一发布机会，远端删除、身份漂移和未知写入禁止盲目重发。
// 参数说明:
//   - live：由当前监督单独持有的运行状态。
//   - ctx：本轮实际网络与资格复验的总预算。
//   - started：当前单调观察起点，用于限制可能迟到的确认。
//
// 返回：采用原可验证状态后的发布结果；暂时远端失败维持上次证据的原有效期限。
func (owner *consulHTTPRegistrationOwner) observe(live *consulHTTPRegistrationRuntime, ctx context.Context, started time.Time) error {
	options := owner.options
	local := live.source.Qualified(options.Registration)
	if !local || live.withdrawing {
		// 本地先失去可用证据，再要求远端摘流。注销未确认即使资格恢复也必须先完成原动作。
		if err := live.signals.observation.Observe(DependencyNotReady, ReadinessUnavailable); err != nil {
			return err
		}
		if live.issued {
			live.withdrawing = true
			if err := live.member.Deregister(ctx); err == nil {
				live.withdrawing = false
				if live.confirmed {
					live.issued = false
					live.acknowledged = false
					live.confirmed = false
					live.blocked = live.blocked || live.unsettledRenewal
					live.nextReport = time.Time{}
					live.passUntil = time.Time{}
				}
			}
		}
		return nil
	}
	if !live.issued {
		if live.blocked {
			// 远端禁用或失权仍有效，自己注销旧记录不能覆盖管理端此前的权限决定。
			return nil
		}
		if live.member == nil {
			member, err := live.openMember(ctx)
			if err != nil {
				return live.signals.observation.Observe(DependencyNotReady, ReadinessUnavailable)
			}
			live.member = member
			live.openMember = nil
		}
		// 先记住唯一可能产生外部写入的身份，响应未知也由此 owner 继续回查和注销。
		live.issued = true
		err := live.member.Register(ctx)
		if errors.Is(err, httpclient.ErrAdmission) {
			live.issued = false
			return nil
		}
		if err == nil {
			live.acknowledged = true
			live.confirmed = true
		} else if consulRevokesEvidence(err) {
			live.blocked = true
			return live.signals.observation.Observe(DependencyNotReady, ReadinessUnavailable)
		}
	}
	if !live.acknowledged {
		// 未获首次写入确认时保留注销责任，但不能用后续健康回查绕过原发布确认或重发身份。
		return nil
	}
	evidence, validUntil, err := owner.inspect(live, ctx, started)
	if live.life.Err() != nil {
		return nil
	}
	if err != nil {
		if consulRevokesEvidence(err) {
			live.blocked = true
			return live.signals.observation.Observe(DependencyNotReady, ReadinessUnavailable)
		}
		return nil
	}
	live.confirmed = evidence != consul.RegistrationMissing
	if evidence == consul.RegistrationMissing || evidence == consul.RegistrationDisabled {
		live.blocked = true
	}
	if evidence != consul.RegistrationHealthy || !live.source.Qualified(options.Registration) {
		// 明确缺席及运维维护不授予新注册机会，上一轮健康立即失效。
		return live.signals.observation.Observe(DependencyNotReady, ReadinessUnavailable)
	}
	if err := ctx.Err(); err != nil {
		return nil
	}
	// 只有原实例重新取得完整健康证据才可解除管理端阻断，单独的本地恢复不授予写入权。
	live.blocked = false
	if err := live.signals.observeRemoteReady(validUntil); err != nil {
		return err
	}
	if !live.startupReady && live.signals.startup.registry != nil {
		// 运行期可用证据先发布；首次确认只解除启动门禁，不能替代后续远端复验。
		if err := live.signals.confirmStartup(); err != nil {
			return err
		}
		live.startupReady = true
	}
	return nil
}

// inspect 核对同一远端注册，按需续报本应用自有的 TTL 检查。
//
// 业务作用：自有检查写入前再次使用原应用资格。续报迟到时维持可确认的保守期限，并保留未决写入责任。
// 参数说明:
//   - live：唯一监督拥有的原注册和续报状态。
//   - ctx：本轮包括读、写和复验的共同预算。
//   - started：该轮单调开始时刻。
//
// 返回：读写得到的实际证据及其最早到期时间；明确缺席或关闭时不提交 passing。
func (owner *consulHTTPRegistrationOwner) inspect(live *consulHTTPRegistrationRuntime, ctx context.Context, started time.Time) (consul.RegistrationEvidence, time.Time, error) {
	options := owner.options
	deadline := started.Add(options.ObservationGrace)
	evidence, err := live.member.Inspect(ctx, owner.catalog, options.Service)
	if err != nil || options.TTL == 0 || evidence == consul.RegistrationDisabled || evidence == consul.RegistrationMissing {
		return evidence, deadline, err
	}
	if !started.Before(live.nextReport) {
		// 仅当前原检查可续报。未知应答不会延长任何已确认的租期。
		live.nextReport = started.Add(options.ReportInterval)
		if err := live.member.ReportTTL(ctx, true); err != nil {
			live.unsettledRenewal = live.unsettledRenewal || errors.Is(err, consul.ErrRegistrationUnknown)
			switch {
			case errors.Is(err, consul.ErrRegistrationMissing):
				return consul.RegistrationMissing, time.Time{}, nil
			case errors.Is(err, consul.ErrCheckMissing):
				return consul.RegistrationUnhealthy, time.Time{}, nil
			default:
				return "", time.Time{}, err
			}
		}
		live.passUntil = started.Add(options.TTL)
		evidence, err = live.member.Inspect(ctx, owner.catalog, options.Service)
	}
	if err == nil && evidence == consul.RegistrationHealthy {
		if live.passUntil.Before(deadline) {
			deadline = live.passUntil
		}
		if !deadline.After(time.Now()) {
			return consul.RegistrationUnhealthy, time.Time{}, nil
		}
	}
	return evidence, deadline, err
}

// stop 终止本应用尚在运行的原注册监督。
//
// 业务作用：撤销共享资格后尽快取消当前读写；借用同一描述失败的其它应用不能关闭原实例。
// 参数说明: 无。
//
// 返回：取消由真实已绑定应用持有的任务，注销仍由 drain 负责。
func (owner *consulHTTPRegistrationOwner) stop() {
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

// drain 等待原监督退出并注销同一远端实例。
//
// 业务作用：在实际读写结束前不释放依赖，只有原所有权的成功注销才能确认外部责任结束。
// 参数说明:
//   - ctx：本次应用停止确定的剩余预算。
//
// 返回：监督及实际注销都完成时为 nil；期限或未知结果保留原身份供应用继续确认。
func (owner *consulHTTPRegistrationOwner) drain(ctx context.Context) error {
	live := owner.live.Load()
	if live == nil {
		return nil
	}
	select {
	case <-live.source.app.Stopping():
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
	// 原监督已经退出，此时仍只按 agent 验证过的身份注销，失败留给相同应用的下一次排干。
	if err := live.member.Deregister(budget); err != nil {
		return err
	}
	live.issued = false
	return nil
}
