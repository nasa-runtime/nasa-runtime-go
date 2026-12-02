package napp

import (
	"context"
	"errors"
	"net/netip"
	"slices"
	"sync"
	"time"

	"nasa/nabase/httpclient"
	"nasa/nadisc"
	consul "nasa/nadisc-consul"
)

// ConsulGRPCRegistrationOptions 固定同一 Consul 目录别名、发布端点及健康维护预算。
type ConsulGRPCRegistrationOptions struct {
	ID               string        // 零值使用 grpc。
	Service          string        // 目录中的逻辑服务别名。
	AdvertiseIP      netip.Addr    // 零值使用具体监听 IP。
	TTL              time.Duration // TTL 模式的零值为三十秒。
	ReportInterval   time.Duration // TTL 模式的零值为五秒。
	HTTPCheck        *consul.HTTPHealthCheck
	HealthInterval   time.Duration // 零值每秒回查。
	HealthTimeout    time.Duration // 单轮总预算，零值三秒。
	ObservationGrace time.Duration // 零值为两个回查间隔加单轮预算。
}

type consulGRPCRegistrationPlan struct {
	agent   *consul.Agent
	catalog *consul.Provider
	options ConsulGRPCRegistrationOptions
}

type consulGRPCRegistration struct {
	plan  consulGRPCRegistrationPlan
	admit httpclient.ExternalAdmission

	mu       sync.Mutex
	member   *consul.Registration
	identity GRPCRegistration

	nextReport time.Time
	passUntil  time.Time
	unsettled  bool
	blocked    bool
}

// NewConsulGRPCRegistration 业务作用：冻结既有 Consul agent 与一致目录，供应用发布实际 gRPC 监听端点。
// 参数说明：
// - agent：宿主已验证的固定写入 agent。
// - catalog：负责确认同一实际服务健康的目录来源。
// - options：明确别名、发布地址和独立健康检查时限。
// 返回：可交给 ServiceOptions.GRPCRegistration 的单代计划，非法预算和服务声明立即拒绝。
func NewConsulGRPCRegistration(agent *consul.Agent, catalog *consul.Provider, options ConsulGRPCRegistrationOptions) (*GRPCRegistrationOptions, error) {
	if agent == nil || catalog == nil || !slices.Contains(catalog.Services(), options.Service) {
		return nil, ErrServicePlan
	}
	if options.ID == "" {
		options.ID = "grpc"
	}
	var host string
	if options.AdvertiseIP.IsValid() {
		ip := options.AdvertiseIP.Unmap()
		if ip.IsUnspecified() || ip.IsMulticast() || ip.Zone() != "" {
			return nil, ErrServicePlan
		}
		host = ip.String()
	}
	if options.HealthInterval == 0 {
		options.HealthInterval = time.Second
	}
	if options.HealthTimeout == 0 {
		options.HealthTimeout = 3 * time.Second
	}
	if options.HealthInterval < 10*time.Millisecond || options.HealthInterval > time.Minute ||
		options.HealthTimeout < 10*time.Millisecond || options.HealthTimeout > time.Minute {
		return nil, ErrServicePlan
	}
	if options.ObservationGrace == 0 {
		options.ObservationGrace = 2*options.HealthInterval + options.HealthTimeout
	}
	if options.ObservationGrace < 10*time.Millisecond || options.ObservationGrace > time.Hour {
		return nil, ErrServicePlan
	}
	if options.HTTPCheck == nil {
		if options.TTL == 0 {
			options.TTL = 30 * time.Second
		}
		if options.ReportInterval == 0 {
			options.ReportInterval = 5 * time.Second
		}
		// TTL 需覆盖两轮间隔、传输及延迟余量，防止正常的串行观察把健康推过到期线。
		if options.TTL > 24*time.Hour || options.TTL%time.Millisecond != 0 ||
			options.ReportInterval < 10*time.Millisecond || options.ReportInterval > time.Minute ||
			options.ReportInterval+options.HealthInterval+options.HealthTimeout+time.Second >= options.TTL {
			return nil, ErrServicePlan
		}
	} else {
		if options.TTL != 0 || options.ReportInterval != 0 {
			return nil, ErrServicePlan
		}
		check := *options.HTTPCheck
		options.HTTPCheck = &check
	}
	provider := &consulGRPCRegistration{
		plan: consulGRPCRegistrationPlan{
			agent:   agent,
			catalog: catalog,
			options: options,
		},
	}
	return &GRPCRegistrationOptions{
		Provider:      provider,
		Service:       options.Service,
		AdvertiseHost: host,
	}, nil
}

// Register 业务作用：按实际 gRPC 监听地址创建唯一归属，保留原声明以处理应答未知和退出。
// 参数说明：
// - ctx：原启动或本地恢复操作的期限。
// - registration：已绑定并进入接流的 gRPC 实例。
// 返回：原 agent 接受发布后成功。写入未知时继续持有同一注册，供原任务摘流。
func (p *consulGRPCRegistration) Register(ctx context.Context, registration GRPCRegistration) error {
	p.mu.Lock()
	if p.member == nil {
		ip, err := netip.ParseAddr(registration.Host)
		if err != nil || registration.Service != p.plan.options.Service {
			p.mu.Unlock()
			return ErrGRPCRegistration
		}
		member, err := p.plan.agent.NewRegistrationFor(p.plan.catalog, registration.Service, consul.RegistrationOptions{
			ID:         p.plan.options.ID,
			Address:    netip.AddrPortFrom(ip, registration.Endpoint.Address.Port()),
			Metadata:   registration.Endpoint.Metadata(),
			TTL:        p.plan.options.TTL,
			HTTPCheck:  p.plan.options.HTTPCheck,
			AdmitWrite: p.admit,
		})
		if err != nil {
			p.mu.Unlock()
			return err
		}
		// 先保存精确的外部身份再交接写入，取消或未知应答仍有同一注销责任。
		p.member, p.identity = member, registration
	}
	member, original := p.member, p.identity
	p.mu.Unlock()
	if registration != original {
		return ErrGRPCRegistration
	}
	return member.Register(ctx)
}

// Deregister 业务作用：按原生命周期撤销 Consul 目录中的固定 gRPC 身份。
// 参数说明：
// - ctx：同一停止步骤的剩余摘流预算。
// - registration：此前交给该运行器的完整身份。
// 返回：同一实例明确缺席或注销成功时成功，冲突或未知结果保留失败。
func (p *consulGRPCRegistration) Deregister(ctx context.Context, registration GRPCRegistration) error {
	p.mu.Lock()
	member, original := p.member, p.identity
	p.mu.Unlock()
	if member == nil {
		return nil
	}
	if registration != original {
		return ErrGRPCDeregistration
	}
	return member.Deregister(ctx)
}

// admitConsulWrite 业务作用：在实际提交点复验原 gRPC 监听、应用生命周期及独立本地依赖。
// 参数说明：
// - ctx：准备好的网络操作期限。
// - submit：在短保护区移交一次有界传输的动作。
// 返回：原监听和本地依赖仍有资格时执行动作。此项自己的目录证据由外部写入产生。
func (r *serviceGRPCRegistration) admitConsulWrite(ctx context.Context, submit func() error) error {
	app := r.grpc.application
	return app.admitWithReadiness(true, r.readiness, "", func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, running := r.grpc.node.Load().DiscoveryEndpoint(); !running {
			// 已失去监听或证书身份时禁止提交新的注册或 passing。
			return ErrNotReady
		}
		return submit()
	})
}

// consulLocalReady 业务作用：只判断当前的本地发布资格，支持健康维护和本地摘流裁决。
// 参数说明：
// - ctx：该观察所在的原生命周期。
// 返回：当前监听、生命周期和其它关键依赖均成立时为 true。
func (r *serviceGRPCRegistration) consulLocalReady(ctx context.Context) bool {
	return r.admitConsulWrite(ctx, func() error {
		return nil
	}) == nil
}

// startConsul 业务作用：在原启动期限内等待独立本地资格和真实 Consul 健康，确认之前保持 gRPC 业务关闭。
// 参数说明：
// - ctx：应用的同代启动预算。
// - registration：实际监听器的冻结身份。
// 返回：首份可用证据的最早失效时刻或启动失败；不重放结果未知的注册写入。
func (r *serviceGRPCRegistration) startConsul(ctx context.Context, registration GRPCRegistration) (time.Time, error) {
	p := r.consul
	tick := time.NewTimer(0)
	defer tick.Stop()
	registered, withdraw := false, false
	for {
		select {
		case <-ctx.Done():
			return time.Time{}, ctx.Err()
		case <-tick.C:
		}
		tick.Reset(p.interval())
		local := r.consulLocalReady(ctx)
		if !local && registered {
			withdraw = true
		}
		if withdraw {
			// 首次证据尚未确认也必须撤销已经可见的实例，避免继续对外公布已失权监听。
			if p.withdraw(ctx, registration) == nil {
				registered, withdraw = false, false
			}
			continue
		}
		if !local || !registered && (p.unsettled || p.blocked) {
			continue
		}
		if !registered {
			result := p.Register(ctx, registration)
			if errors.Is(result, httpclient.ErrAdmission) {
				continue
			}
			if result != nil {
				return time.Time{}, result
			}
			registered = true
		}
		evidence, deadline, err := p.observeRound(ctx)
		if err == nil && evidence == consul.RegistrationHealthy && deadline.After(time.Now()) && r.consulLocalReady(ctx) {
			return deadline, nil
		}
	}
}

// monitorConsul 业务作用：串行维护同一 Consul 注册，只有已确认的本地摘流允许同一身份重新发布。
// 参数说明：
// - ctx：应用运行期，停止时取消原轮次。
// - registration：已冻结并持有摘流责任的实例身份。
// 返回：停机时退出并由原任务注销，未确认的恢复写入交给停止路径处理。
func (r *serviceGRPCRegistration) monitorConsul(ctx context.Context, registration GRPCRegistration) error {
	p := r.consul
	interval := p.interval()
	tick := time.NewTimer(interval)
	defer tick.Stop()
	withdraw, withdrawn := false, false
	for {
		select {
		case <-ctx.Done():
			return context.Canceled
		case <-r.grpc.application.Stopping():
			return context.Canceled
		case <-tick.C:
		}
		tick.Reset(interval)
		local := r.consulLocalReady(ctx)
		if !local && !withdrawn {
			withdraw = true
		}
		if withdraw {
			// 本地失权先冻结就绪，再摘除通过独立 HTTP 检查仍可能被选中的实例。
			if err := r.readiness.Observe(DependencyNotReady, ReadinessUnavailable); err != nil {
				return err
			}
			if p.withdraw(ctx, registration) == nil {
				withdraw, withdrawn = false, true
			}
			continue
		}
		if !local || withdrawn && (p.unsettled || p.blocked) {
			continue
		}
		if withdrawn {
			// 只有自己明确确认了旧身份摘流，才允许本地资格恢复时重新发布同一记录。
			budget, cancel := context.WithTimeout(ctx, p.plan.options.HealthTimeout)
			result := p.Register(budget, registration)
			cancel()
			if errors.Is(result, httpclient.ErrAdmission) {
				continue
			}
			if result != nil {
				return result
			}
			withdrawn = false
		}
		if err := r.observeConsul(ctx); err != nil {
			return err
		}
	}
}

// interval 业务作用：选择本轮后下一次健康或 TTL 维护应检查的最早间隔。
// 参数说明: 无。
// 返回：HTTP 模式使用健康回查间隔；TTL 同时覆盖通过状态的报告节拍。
func (p *consulGRPCRegistration) interval() time.Duration {
	options := p.plan.options
	if options.ReportInterval > 0 {
		return min(options.HealthInterval, options.ReportInterval)
	}
	return options.HealthInterval
}

// withdraw 业务作用：在本地失权时主动撤销原实例，仅在远端确认后释放本轮健康期限。
// 参数说明：
// - parent：当前注册任务的停止或维护预算。
// - registration：需撤销的同一原实例。
// 返回：注销确认后可结束摘流。未知结果继续保留在原注册责任内。
func (p *consulGRPCRegistration) withdraw(parent context.Context, registration GRPCRegistration) error {
	ctx, cancel := context.WithTimeout(parent, p.plan.options.HealthTimeout)
	defer cancel()
	if err := p.Deregister(ctx, registration); err != nil {
		return err
	}
	p.nextReport, p.passUntil = time.Time{}, time.Time{}
	return nil
}

// observeConsul 业务作用：只发布仍在原期限和本地资格内的 Consul 健康事实。
// 参数说明：
// - ctx：本代受管注册的实际运行周期。
// 返回：明确负面证据撤回就绪，暂时查询失败按上一证据的原截止点失效。
func (r *serviceGRPCRegistration) observeConsul(ctx context.Context) error {
	evidence, deadline, err := r.consul.observeRound(ctx)
	if ctx.Err() != nil || !r.grpc.application.gate.transportReady() {
		return context.Canceled
	}
	switch {
	case err == nil && evidence == consul.RegistrationHealthy && r.consulLocalReady(ctx):
		return r.readiness.ObserveReadyUntil(deadline)
	case err == nil || errors.Is(err, httpclient.ErrAdmission) || consulRevokesEvidence(err):
		// 明确撤权、远端维护、缺席和不健康优先撤回旧发布，不依赖上一次证据自然到期。
		return r.readiness.Observe(DependencyNotReady, ReadinessUnavailable)
	default:
		return nil
	}
}

// observeRound 业务作用：在同一轮原预算内验证远端状态，并按健康模式延长本 owner 可用期。
// 参数说明：
// - parent：启动或持续维护的外部期限。
// 返回：精确后端结果与保守失效期限。维护、远端删除或权威冲突不会触发注册重写。
func (p *consulGRPCRegistration) observeRound(parent context.Context) (evidence consul.RegistrationEvidence, deadline time.Time, err error) {
	options := p.plan.options
	ctx, cancel := context.WithTimeout(parent, options.HealthTimeout)
	defer cancel()
	defer func() {
		p.trackRemoteEvidence(evidence, err)
	}()
	started := time.Now()
	evidence, err = p.member.Inspect(ctx, p.plan.catalog, options.Service)
	if err != nil {
		return "", time.Time{}, err
	}
	if options.ReportInterval > 0 && !started.Before(p.nextReport) && evidence != consul.RegistrationDisabled && evidence != consul.RegistrationMissing {
		// 仅原身份健康尚待确认或已确认时延长 TTL，不以未知或明确摘流状态授权 passing。
		p.nextReport = started.Add(options.ReportInterval)
		if err := p.member.ReportTTL(ctx, true); err != nil {
			p.unsettled = p.unsettled || errors.Is(err, consul.ErrRegistrationUnknown)
			if errors.Is(err, consul.ErrRegistrationMissing) {
				return consul.RegistrationMissing, time.Time{}, nil
			}
			if errors.Is(err, consul.ErrCheckMissing) {
				return consul.RegistrationUnhealthy, time.Time{}, nil
			}
			return "", time.Time{}, err
		}
		p.passUntil = started.Add(options.TTL)
		started = time.Now()
		evidence, err = p.member.Inspect(ctx, p.plan.catalog, options.Service)
	}
	if err != nil || evidence != consul.RegistrationHealthy {
		return evidence, time.Time{}, err
	}
	deadline = started.Add(options.ObservationGrace)
	if options.ReportInterval > 0 && p.passUntil.Before(deadline) {
		deadline = p.passUntil
	}
	if !deadline.After(time.Now()) {
		return consul.RegistrationUnhealthy, time.Time{}, nil
	}
	return evidence, deadline, nil
}

// trackRemoteEvidence 业务作用：保留管理端维护和删除的决定，防止本地资格变化把它误解成重建许可。
// 参数说明：
// - evidence：本轮已经确认的远端状态。
// - err：后端返回的稳定证据错误。
// 返回：更新原注册的重建资格；仅原实例重新确认为健康时解除远端阻断。
func (p *consulGRPCRegistration) trackRemoteEvidence(evidence consul.RegistrationEvidence, err error) {
	switch {
	case consulRevokesEvidence(err), evidence == consul.RegistrationDisabled, evidence == consul.RegistrationMissing:
		p.blocked = true
	case err == nil && evidence == consul.RegistrationHealthy:
		p.blocked = false
	}
}

// consulRevokesEvidence 业务作用：区分确定失权或冲突与暂时不可用，保证失权立即关闭旧就绪资格。
// 参数说明：
// - err：原 agent 或目录固定报告的读取与资格错误。
// 返回：权限、证据或原身份发生不可接受的变化时为 true。
func consulRevokesEvidence(err error) bool {
	return errors.Is(err, nadisc.ErrAuthority) || errors.Is(err, nadisc.ErrEvidence) || errors.Is(err, consul.ErrAgentIdentity) ||
		errors.Is(err, consul.ErrRegistrationOwned) || errors.Is(err, consul.ErrCheckConflict)
}
