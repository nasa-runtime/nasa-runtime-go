package napp

import (
	"context"
	"errors"
	"net/netip"
	"strings"
	"sync"
	"time"
	"unicode"

	"nasa/nagrpc"
)

const (
	serviceGRPCRegistrationName = "napp.grpc.registration"
	grpcRegistrationStopBudget  = 3 * time.Second
)

var (
	ErrGRPCRegistration   = errors.New("napp: gRPC endpoint registration failed")
	ErrGRPCDeregistration = errors.New("napp: gRPC endpoint deregistration unconfirmed")
)

// GRPCRegistration 为提供者固定逻辑服务、对外地址及实际 gRPC 端口和身份元数据。
type GRPCRegistration struct {
	Service  string
	Host     string
	Endpoint nagrpc.DiscoveryEndpoint
}

// GRPCRegistrationProvider 执行同一真实实例的发布和摘流。
type GRPCRegistrationProvider interface {
	// Register 业务作用：发布确切的实际 gRPC 监听端点。
	// 参数说明：
	// - ctx：原启动剩余期限。
	// - registration：当前实例的固定身份。
	// 返回：确认写入成功时返回 nil。失败或取消可能已经写入，原调用须负责等待其工作退出。
	Register(ctx context.Context, registration GRPCRegistration) error

	// Deregister 业务作用：撤销同一身份的新发布，允许注册应答丢失后按原身份摘流。
	// 参数说明：
	// - ctx：全局停机及本步骤剩余期限。
	// - registration：提交时相同的原实例身份。
	// 返回：确认当前实例已撤销或不存在时成功。未获确认返回错误，调用不得分离派生工作。
	Deregister(ctx context.Context, registration GRPCRegistration) error
}

// GRPCRegistrationOptions 固定注册提供者、逻辑服务及可选对外主机。
type GRPCRegistrationOptions struct {
	Provider      GRPCRegistrationProvider
	Service       string
	AdvertiseHost string
	Health        *GRPCRegistrationHealthOptions
}

type serviceGRPCRegistration struct {
	grpc            *serviceGRPC
	options         GRPCRegistrationOptions
	health          *grpcRegistrationHealth
	lease           *nacosGRPCRegistration
	consul          *consulGRPCRegistration
	readiness       ReadinessContributor
	listenerReady   chan struct{}
	retired         chan struct{}
	startupDeadline time.Time

	mu           sync.Mutex
	stopping     bool
	attempted    bool
	finished     bool
	watching     bool
	cancelActive context.CancelFunc
	stopCtx      context.Context
	cancelStop   context.CancelFunc
}

// newServiceGRPCRegistration 业务作用：在启动前冻结监听器外部注册的来源、逻辑名和地址策略。
// 参数说明：
// - grpc：拥有实际监听器和停机责任的应用组件。
// - options：宿主提供的固定注册及对外主机声明。
// 返回：单次注册生命周期。缺少来源、无效服务名或地址声明时不准备注册。
func newServiceGRPCRegistration(grpc *serviceGRPC, options GRPCRegistrationOptions) (*serviceGRPCRegistration, error) {
	if options.Provider == nil || len(options.Service) == 0 || len(options.Service) > 512 ||
		strings.TrimSpace(options.Service) != options.Service || strings.ContainsFunc(options.Service, unicode.IsControl) {
		return nil, ErrServicePlan
	}
	options.Service = strings.Clone(options.Service)
	if options.AdvertiseHost != "" {
		host, err := nagrpc.NormalizeAuthority(options.AdvertiseHost)
		if err != nil {
			return nil, errors.Join(ErrServicePlan, err)
		}
		if address, parseErr := netip.ParseAddr(host); parseErr == nil && address.IsUnspecified() {
			return nil, ErrServicePlan
		}
		options.AdvertiseHost = host
	}
	health, err := prepareGRPCRegistrationHealth(options.Provider, options.Health)
	if err != nil {
		return nil, err
	}
	options.Health = nil
	lease, _ := options.Provider.(*nacosGRPCRegistration)
	owner := &serviceGRPCRegistration{
		grpc:          grpc,
		options:       options,
		health:        health,
		lease:         lease,
		listenerReady: make(chan struct{}),
		retired:       make(chan struct{}),
	}
	if plan, ok := options.Provider.(*consulGRPCRegistration); ok && plan != nil {
		// 每个运行器维护自己的固定 Service ID 和停机状态，即使宿主复用同一配置也不共享实参。
		owner.consul = &consulGRPCRegistration{
			plan:  plan.plan,
			admit: owner.admitConsulWrite,
		}
		owner.options.Provider = owner.consul
	}
	return owner, nil
}

// run 业务作用：在真实接流后注册固定端点，实际确认后才使应用取得注册就绪并开始可选回查。
// 参数说明：
// - ctx：受管任务组的生命周期取消。
// 返回：进入停机时摘流原实例。启动期限、注册失败和摘流不确定性由原应用记录。
func (r *serviceGRPCRegistration) run(ctx context.Context) (err error) {
	app := r.grpc.application
	select {
	case <-ctx.Done():
		return context.Canceled
	case <-app.Stopping():
		return context.Canceled
	case <-r.listenerReady:
	}
	node := r.grpc.node.Load()
	endpoint, available := node.DiscoveryEndpoint()
	if !available {
		if !app.gate.transportReady() {
			return context.Canceled
		}
		return ErrGRPCRegistration
	}
	host := r.options.AdvertiseHost
	if host == "" {
		if endpoint.Address.Addr().IsUnspecified() {
			// 通配地址不能代表注册中心可拨号的发布地址。
			return ErrGRPCRegistration
		}
		host = endpoint.Address.Addr().Unmap().String()
	}
	info := GRPCRegistration{
		Service:  r.options.Service,
		Host:     host,
		Endpoint: endpoint,
	}
	lifetime, stopActive := context.WithCancel(ctx)
	defer stopActive()
	startup, cancel := context.WithDeadline(lifetime, r.startupDeadline)
	defer cancel()
	if err := r.beginRegistration(startup, stopActive); err != nil {
		return err
	}
	defer func() {
		if cleanup := r.deregister(info); cleanup != nil {
			err = errors.Join(err, cleanup)
		}
	}()
	defer func() {
		r.failStartup(err)
	}()
	stopWatch := context.AfterFunc(startup, func() {
		if startup.Err() == context.DeadlineExceeded {
			// 取消通知不证明注册已退出。到达原期限仍先关闭入口，由原任务继续负责真实操作和摘流。
			r.failStartup(context.DeadlineExceeded)
		}
	})
	defer stopWatch()
	var result error
	var confirmedUntil time.Time
	if r.consul != nil {
		confirmedUntil, result = r.startConsul(startup, info)
	} else {
		result = r.options.Provider.Register(startup, info)
	}
	registrationDeadline := startup.Err()
	cancel()
	if result != nil || registrationDeadline != nil {
		if !app.gate.transportReady() && registrationDeadline != context.DeadlineExceeded {
			return context.Canceled
		}
		return errors.Join(ErrGRPCRegistration, registrationDeadline)
	}
	if !app.gate.transportReady() {
		return context.Canceled
	}
	if r.consul != nil {
		// 后端注册写入并不足以开放受理，首次 passing 与目录事实成立才交付有限期就绪。
		if err := r.readiness.ObserveReadyUntil(confirmedUntil); err != nil {
			return err
		}
		return r.monitorConsul(lifetime, info)
	}
	if err := r.readiness.Observe(DependencyReady, ReadinessHealthy); err != nil {
		return err
	}
	if r.health != nil || r.lease != nil {
		return r.monitorRegistration(lifetime, info)
	}
	select {
	case <-ctx.Done():
	case <-app.Stopping():
	}
	return context.Canceled
}

// failStartup 业务作用：在临界注册退出或超时后，先于远端摘流永久撤销初代运行的接流资格。
// 参数说明：
// - cause：已封闭的启动、观察或期限错误。异常退出时可为空。
// 返回：只登记仍在运行的实例，已出现的应用停止原因保持不变。实际提供者任务仍持有排干责任。
func (r *serviceGRPCRegistration) failStartup(cause error) {
	app := r.grpc.application
	app.stopControl.Lock()
	defer app.stopControl.Unlock()
	if !app.gate.transportReady() {
		return
	}
	// 应答缺失不能证明注册未生效，必须先关门和冻结停机期限，再允许原任务摘流。
	err := errors.Join(ErrCriticalTaskExit, ErrGRPCRegistration, cause)
	app.recordFailure(err)
	app.beginStopLocked(StopCriticalFailure, err, SignalNone)
}

// beginRegistration 业务作用：在共享生命周期与实例状态下登记可能产生外部副作用的唯一注册尝试。
// 参数说明：
// - ctx：绑定原启动截止时间的注册预算。
// - cancel：撤销该注册、续约及回查的实际取消权。
// 返回：仍有运行权并取得注册责任时返回 nil。失权或期限耗尽时不授权外部动作。
func (r *serviceGRPCRegistration) beginRegistration(ctx context.Context, cancel context.CancelFunc) error {
	gate := r.grpc.application.gate
	gate.mu.RLock()
	defer gate.mu.RUnlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	// 应用关门或该实例开始摘流后，迟到任务不能登记一次新外部写入。
	if gate.closed || r.stopping {
		return context.Canceled
	}
	if err := ctx.Err(); err != nil {
		return errors.Join(ErrGRPCRegistration, err)
	}
	r.attempted = true
	r.cancelActive = cancel
	return nil
}

// stopBeforeTransport 业务作用：先停止注册、续约和回查，给原实例一次受限的摘流机会。
// 参数说明: 无。
// 返回：已有外部登记未真实结束时为 true，监督者将在完成或子预算耗尽后停止原监听器。
func (r *serviceGRPCRegistration) stopBeforeTransport() bool {
	parent := r.grpc.application.shutdownContext()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stopping = true
	if !r.attempted || r.finished {
		return false
	}
	if r.cancelActive != nil {
		r.cancelActive()
	}
	ctx := r.stopScopeLocked(parent)
	if !r.watching {
		// 提供者违反取消仍不能让端口无限停在 Running，由同一截止时间负责兜底。
		r.watching = true
		go r.stopTransportAtDeregistration(ctx)
	}
	return true
}

// stopScopeLocked 业务作用：使提供者摘流和监听器兜底共用同一子截止时间。
// 参数说明：
// - parent：原应用的共享停机上下文。
// 返回：固定且最多为三秒的剩余预算。调用方持有实例状态锁。
func (r *serviceGRPCRegistration) stopScopeLocked(parent context.Context) context.Context {
	if r.stopCtx == nil {
		r.stopCtx, r.cancelStop = context.WithTimeout(parent, grpcRegistrationStopBudget)
	}
	return r.stopCtx
}

// stopTransportAtDeregistration 业务作用：在原摘流完成后结束接流，避免无法确认的提供者永久保留监听器。
// 参数说明：
// - ctx：原摘流共用的有界期限。
// 返回：先完成或先超时均停止实际接流。先前受理的请求仍由原监听器排干。
func (r *serviceGRPCRegistration) stopTransportAtDeregistration(ctx context.Context) {
	select {
	case <-r.retired:
	case <-ctx.Done():
	}
	r.grpc.stopTransport()
}

// deregister 业务作用：在真实注册返回后按同一身份尝试摘流，即使前次应答缺失也保留外部清理责任。
// 参数说明：
// - registration：注册时提交给同一提供者的原身份。
// 返回：摘流确认后成功，超时或无法确认时保留固定生命周期错误。实际 provider 栈退出前保持应用责任。
func (r *serviceGRPCRegistration) deregister(registration GRPCRegistration) (err error) {
	app := r.grpc.application
	parent := app.shutdownContext()
	r.mu.Lock()
	r.stopping = true
	ctx := r.stopScopeLocked(parent)
	r.mu.Unlock()
	defer r.finishDeregistration()
	returned := false
	defer func() {
		if !returned {
			_ = recover()
			err = ErrGRPCDeregistration
		}
		if err != nil {
			app.observeFailureHistory(app.recordFailure(err))
		}
	}()
	defer func() {
		// 原输出或取消都不能跳过相同实例的摘流，只有真实提供者结果才能确认远端删除。
		result := r.options.Provider.Deregister(ctx, registration)
		if result != nil || ctx.Err() != nil {
			err = errors.Join(ErrGRPCDeregistration, ctx.Err())
		}
		returned = true
	}()
	_ = r.readiness.Observe(DependencyNotReady, ReadinessUnavailable)
	return nil
}

// finishDeregistration 业务作用：向监听器交付真实摘流操作退出的事实并释放其计时器。
// 参数说明: 无。
// 返回：原外部操作已退出，监听器可推进实际排干。远端不确定性已经由原操作保留。
func (r *serviceGRPCRegistration) finishDeregistration() {
	r.mu.Lock()
	cancel := r.cancelStop
	r.finished = true
	r.cancelActive = nil
	close(r.retired)
	r.mu.Unlock()
	cancel()
}
