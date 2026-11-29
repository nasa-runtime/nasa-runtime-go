package napp

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"time"

	"nasa/nabudget"
	saga "nasa/nasaga-runtime"
)

// SagaParticipantInitializer 是 Service 内 Saga 参与端 HTTP 续租的固定初始化器身份。
const SagaParticipantInitializer = "saga-participant"

const sagaParticipantResource = "capabilities"

// ErrSagaParticipantPlan 表示参与端无法在固定应用和 Registry 合同下启动。
var ErrSagaParticipantPlan = errors.New("napp: invalid Saga participant plan")

// SagaParticipantOptions 固定同一副本的 Registry、步骤能力和整批请求期限。
type SagaParticipantOptions struct {
	Registry       saga.HTTPTransportConfig
	Capabilities   []saga.HTTPCapability
	RequestTimeout time.Duration
}

// ManagedSagaParticipant 为应用内的执行入口提供同代租约准入。
type ManagedSagaParticipant struct {
	app           *Application
	set           *saga.CapabilitySet
	commandsBound atomic.Bool
}

type sagaParticipantOwner struct {
	client *saga.HTTPClient
	set    *saga.CapabilitySet
}

// NewSagaParticipantInitializer 业务作用：把同一 Saga 副本的步骤租约绑定到 Service 的启动、就绪和停机。
// 参数说明：
// - options：固定的步骤清单、Registry 客户端配置和每轮登记总时限。每个实际副本使用独立副本身份。
// 返回：Hosted 初始化器。准备阶段建立独立客户端，应用开放后才登记能力；配置或步骤权威不符时拒绝启动。
func NewSagaParticipantInitializer(options SagaParticipantOptions) (Initializer, error) {
	if len(options.Capabilities) == 0 || len(options.Capabilities) > saga.MaxCapabilitySetMembers ||
		options.Registry.Signer == nil || options.RequestTimeout <= 0 || options.RequestTimeout > nabudget.MaxRequestDuration {
		return Initializer{}, ErrSagaParticipantPlan
	}
	options.Capabilities = slices.Clone(options.Capabilities)
	signer := *options.Registry.Signer
	options.Registry.Signer = &signer
	if options.Registry.RootCAs != nil {
		options.Registry.RootCAs = options.Registry.RootCAs.Clone()
	}
	return Initializer{
		Name: SagaParticipantInitializer,
		Kind: HostedInitializer,
		Initialize: func(_ context.Context, scope *Scope) error {
			return installSagaParticipant(scope, options)
		},
	}, nil
}

// installSagaParticipant 业务作用：在应用开放前登记确切租约来源及其客户端的唯一清理责任。
// 参数说明：
// - scope：当前 Service 初始化阶段。
// - options：已经冻结的步骤、Registry 身份和登记预算。
// 返回：资源、关键就绪证据和受管任务完整登记后成功；部分准备由启动回退清理。
func installSagaParticipant(scope *Scope, options SagaParticipantOptions) error {
	owner := &sagaParticipantOwner{}
	// 先移交客户端清理责任，后续构造、登记或日志失败都不会遗留 HTTP 连接。
	if err := RegisterInitializerCleanup(scope, "saga-participant-http", owner.close); err != nil {
		return err
	}
	client, err := saga.NewHTTPClient(options.Registry)
	if err != nil {
		return err
	}
	owner.client = client
	set, err := saga.NewCapabilitySet(client, options.Capabilities)
	if err != nil {
		return err
	}
	owner.set = set
	health, err := RegisterInitializerReadiness(scope, SagaParticipantInitializer, ReadinessPolicy{
		AffectsReady:      true,
		FailureThreshold:  1,
		RecoveryThreshold: 1,
	})
	if err != nil {
		return err
	}
	participant := &ManagedSagaParticipant{
		app: scope.directory.application,
		set: set,
	}
	if err := RegisterInitializerResource(scope, sagaParticipantResource, participant); err != nil {
		return err
	}
	return StageInitializerTask(scope, InitializerTask{
		Name: "saga-participant.renew",
		Role: CriticalTask,
		Factory: func(context.Context) (func(context.Context) error, error) {
			return func(ctx context.Context) error {
				return participant.renew(ctx, health, options.RequestTimeout)
			}, nil
		},
	})
}

// LookupSagaParticipant 业务作用：向声明依赖的初始化器交付同代 Saga 执行准入，用于绑定业务入口。
// 参数说明：
// - scope：声明依赖 SagaParticipantInitializer 的当前阶段作用域。
// 返回：原应用的单一参与端句柄；未声明依赖、资源缺失或退役时拒绝。
func LookupSagaParticipant(scope *Scope) (*ManagedSagaParticipant, error) {
	handle, err := LookupInitializerResource[*ManagedSagaParticipant](scope, SagaParticipantInitializer, sagaParticipantResource)
	if err != nil {
		return nil, err
	}
	return handle.value, nil
}

// Allows 业务作用：按当前应用和同代原步骤租约复验 Saga 命令的执行资格。
// 参数说明：
// - key：命令绑定的租户、流程和定义版本。
// - seal：命令引用的完整定义摘要。
// - step：命令要求执行的冻结步骤。
// 返回：应用仍开放且该命令属于当前有效能力时为真；每个命令开始时应独立复验。
func (p *ManagedSagaParticipant) Allows(key saga.DefinitionKey, seal, step string) bool {
	if p == nil || p.app == nil {
		return false
	}
	allowed := false
	err := p.app.admitReady(func() error {
		allowed = p.set.Allows(key, seal, step)
		return nil
	})
	return err == nil && allowed
}

// renew 业务作用：在已开放 Service 的任务内持续登记同一副本，按整批租约更新应用就绪。
// 参数说明：
// - ctx：原受管任务的取消范围。
// - health：本应用的确切租约证据槽。
// - timeout：一轮登记共用的正总时限。
// 返回：应用关闭时退出；远端失败时先撤销就绪再退避，之后允许凭完整新收据恢复。
func (p *ManagedSagaParticipant) renew(ctx context.Context, health ReadinessContributor, timeout time.Duration) error {
	defer func() {
		// 退出先关闭执行及登记资格，退役日志不延后本地保护。
		p.set.StopAdmission()
		_ = health.Observe(DependencyNotReady, ReadinessUnavailable)
	}()
	for ctx.Err() == nil {
		// 此轮生成自己的就绪证据，按生命周期门禁受理，初始未知不会阻塞首轮登记。
		if err := p.app.gate.Admit(func() error {
			return nil
		}); err != nil {
			return nil
		}
		delay, err := p.renewRound(ctx, health, timeout)
		if err != nil {
			return err
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return ctx.Err()
}

// renewRound 业务作用：以一次共同预算取得整组租约，先发布就绪或摘流结果，再完成本轮清理。
// 参数说明：
// - ctx：原续租任务的取消范围。
// - health：独立记录本副本租约证据的贡献者。
// - timeout：本轮请求共用的有限时限。
// 返回：成功登记时按剩余期限调度下一次。可恢复的登记或预算失败先摘流并退避一秒；取消或发布失败结束任务。
func (p *ManagedSagaParticipant) renewRound(ctx context.Context, health ReadinessContributor, timeout time.Duration) (time.Duration, error) {
	budget, renewalErr := nabudget.NewRequest(ctx, timeout)
	var deadline time.Time
	if renewalErr == nil {
		defer budget.Cancel()
		deadline, renewalErr = p.set.Renew(budget, "")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if renewalErr == nil && deadline.After(time.Now()) {
		// 只发布整轮仍有效的最早单调期限，读取端会独立判断是否过期。
		err := health.ObserveReadyUntil(deadline)
		return max(time.Millisecond, time.Until(deadline)/3), err
	}
	// 远端失败或无法创建有效请求预算时，先撤销应用证据，再进行退避。
	return time.Second, health.Observe(DependencyNotReady, ReadinessUnavailable)
}

// close 业务作用：撤销参与端租约准入，等原登记责任退出后释放本应用的 Registry 客户端。
// 参数说明：
// - ctx：原应用的共享停机期限。
// 返回：实际排干和客户端关闭的结果；期限结束时不提前释放仍被登记使用的资源。
func (o *sagaParticipantOwner) close(ctx context.Context) error {
	if o.set != nil {
		// 也覆盖启动失败且从未开始受管任务的情形。
		o.set.StopAdmission()
		if err := o.set.Wait(ctx); err != nil {
			return err
		}
	}
	if o.client == nil {
		return nil
	}
	return o.client.Close(ctx)
}
