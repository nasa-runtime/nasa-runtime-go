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

// monitorHealth 业务作用：按固定节拍回查原实例，区分确认缺席和查询失败并更新共享准入证据。
// 参数说明：
// - ctx：实际注册任务的运行寿命，由宿主停机撤销。
// - registration：注册时提交的同一实例身份。
// 返回：停机后结束轮次，等待实际回查退出再交给原任务摘流。回查只发布状态，不重新注册。
func (r *serviceGRPCRegistration) monitorHealth(ctx context.Context, registration GRPCRegistration) error {
	app := r.grpc.application
	timer := time.NewTimer(r.health.options.Interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return context.Canceled
		case <-app.Stopping():
			return context.Canceled
		case <-timer.C:
		}
		if ctx.Err() != nil || !app.gate.Ready() {
			// 全局关门后不再发起下一次远端回查，已经授权的原轮次仍由本任务持有。
			return context.Canceled
		}
		healthy, err := r.health.check(ctx, registration)
		if ctx.Err() != nil || !app.gate.Ready() {
			// 停机前的迟到结果不能重新发布接流证据，先退出回查再摘流。
			return context.Canceled
		}
		state, reason := DependencyReady, ReadinessHealthy
		if err != nil {
			// 查询失败无法确立实例缺席，只发布探测降级。
			state, reason = DependencyDegraded, ReadinessProbeTimeout
		} else if !healthy {
			state, reason = DependencyDegraded, ReadinessUnavailable
			if r.health.options.Critical {
				// 关键实例缺席时在共享门禁中撤销新 RPC，已持有的请求保持原责任。
				state = DependencyNotReady
			}
		}
		if err := r.readiness.Observe(state, reason); err != nil {
			return err
		}
		timer.Reset(r.health.options.Interval)
	}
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
