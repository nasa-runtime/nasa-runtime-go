package napp

import (
	"context"
	"time"
)

// GRPCRegistrationHealthProvider 由同一注册提供者实现，用于回查实际流量候选。
type GRPCRegistrationHealthProvider interface {
	// RegistrationHealthy 业务作用：确认原注册实例是否仍在可承载流量的权威集合中。
	// 参数说明：
	// - ctx：原生命周期派生的单轮回查期限。
	// - registration：注册时使用的固定实例身份。
	// 返回：在集合中为 true，完整查询确认缺席为 false。无法取得权威结果返回错误，退出前等待实际工作。
	RegistrationHealthy(ctx context.Context, registration GRPCRegistration) (bool, error)
}

// GRPCRegistrationHealthOptions 固定注册后回查的周期、单步期限和缺席处理策略。
type GRPCRegistrationHealthOptions struct {
	Interval time.Duration // 零值为五秒，每轮真实退出后开始等待。
	Timeout  time.Duration // 零值为三秒，停机会提前取消。
	Critical bool          // 确认缺席时暂停新 RPC，默认只标记降级。
}

type grpcRegistrationHealth struct {
	provider GRPCRegistrationHealthProvider
	options  GRPCRegistrationHealthOptions
}

// prepareGRPCRegistrationHealth 业务作用：在启动前校验并冻结可选周期回查，只采用原注册提供者的权威。
// 参数说明：
// - provider：注册和摘流使用的固定提供者。
// - options：可选回查声明，空值保留单次注册。
// 返回：已冻结的回查策略或空值。来源没有回查能力、周期或单轮期限超出边界时拒绝整个启动计划。
func prepareGRPCRegistrationHealth(provider GRPCRegistrationProvider, options *GRPCRegistrationHealthOptions) (*grpcRegistrationHealth, error) {
	if options == nil {
		return nil, nil
	}
	checker, exists := provider.(GRPCRegistrationHealthProvider)
	if !exists {
		return nil, ErrServicePlan
	}
	policy := *options
	if policy.Interval == 0 {
		policy.Interval = 5 * time.Second
	}
	if policy.Timeout == 0 {
		policy.Timeout = 3 * time.Second
	}
	if policy.Interval < 10*time.Millisecond || policy.Interval > time.Hour || policy.Timeout < 10*time.Millisecond || policy.Timeout > time.Minute {
		return nil, ErrServicePlan
	}
	return &grpcRegistrationHealth{
		provider: checker,
		options:  policy,
	}, nil
}

// monitorRegistration 业务作用：按各自节拍串行推进原实例的健康回查和续约，避免远端操作跨越注销顺序。
// 参数说明：
// - ctx：实际注册任务的运行寿命，由宿主停机撤销。
// - registration：注册时提交的同一实例身份。
// 返回：停机停止后续轮次，等待实际提供者退出再交给原任务摘流。回查只观察，续约确认过期后才恢复登记。
func (r *serviceGRPCRegistration) monitorRegistration(ctx context.Context, registration GRPCRegistration) error {
	app := r.grpc.application
	var healthTick, leaseTick <-chan time.Time
	var healthTimer, leaseTimer *time.Timer
	if r.health != nil {
		healthTimer = time.NewTimer(r.health.options.Interval)
		defer healthTimer.Stop()
		healthTick = healthTimer.C
	}
	if r.lease != nil {
		leaseTimer = time.NewTimer(r.lease.interval)
		defer leaseTimer.Stop()
		leaseTick = leaseTimer.C
	}
	for {
		select {
		case <-ctx.Done():
			return context.Canceled
		case <-app.Stopping():
			return context.Canceled
		case <-healthTick:
			if err := r.observeHealthRound(ctx, registration); err != nil {
				return err
			}
			healthTimer.Reset(r.health.options.Interval)
		case <-leaseTick:
			if err := r.renewLease(ctx, registration); err != nil {
				return err
			}
			leaseTimer.Reset(r.lease.interval)
		}
	}
}

// registrationActive 业务作用：在远端轮次前后复验原实例运行权，防止停机中登记下一外部动作或重新发布就绪。
// 参数说明：
// - ctx：当前实际提供者工作所属的生命周期或轮次预算。
// 返回：预算有效且全局仍接流时为 true。已授权的实际调用必须继续由原任务等待。
func (r *serviceGRPCRegistration) registrationActive(ctx context.Context) bool {
	return ctx.Err() == nil && r.grpc.application.gate.transportReady()
}

// observeHealthRound 业务作用：把原成员健康查询转换为共享就绪证据，区分确认缺席和查询失败。
// 参数说明：
// - ctx：实际注册生命周期。
// - registration：本实例已发布的固定身份。
// 返回：正常观察后成功。停机后不再使用迟到结果推进就绪。
func (r *serviceGRPCRegistration) observeHealthRound(ctx context.Context, registration GRPCRegistration) error {
	if !r.registrationActive(ctx) {
		// 全局关门后不能继续发起远端回查。
		return context.Canceled
	}
	healthy, err := r.health.check(ctx, registration)
	if !r.registrationActive(ctx) {
		// 原回查已经实际退出，迟到事实不得再次授权接流。
		return context.Canceled
	}
	if err != nil {
		// 查询失败无法确立实例缺席，只发布探测降级。
		return r.readiness.Observe(DependencyDegraded, ReadinessProbeTimeout)
	}
	if !healthy {
		return r.observeRegistrationMissing()
	}
	return r.readiness.Observe(DependencyReady, ReadinessHealthy)
}

// observeRegistrationMissing 业务作用：按冻结策略记录权威确认的原实例缺席。
// 参数说明: 无。
// 返回：关键缺席撤销新受理，普通缺席只记录降级。已获得资格的业务继续持有实际责任。
func (r *serviceGRPCRegistration) observeRegistrationMissing() error {
	state := DependencyDegraded
	if r.health == nil || r.health.options.Critical {
		// 失去权威证据时立即阻止使用关键注册，新调用不能依据旧 Ready 接流。
		state = DependencyNotReady
	}
	return r.readiness.Observe(state, ReadinessUnavailable)
}

// check 业务作用：给一次权威回查分配独立的短期限，同时保留对源调用实际退出的责任。
// 参数说明：
// - parent：当前注册实例的运行期取消。
// - registration：唯一冻结的回查身份。
// 返回：在单轮期限内采集的结果。迟到的肯定答复按探测失败处理。
func (h *grpcRegistrationHealth) check(parent context.Context, registration GRPCRegistration) (bool, error) {
	ctx, cancel := context.WithTimeout(parent, h.options.Timeout)
	defer cancel()
	healthy, err := h.provider.RegistrationHealthy(ctx, registration)
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	return healthy, err
}
