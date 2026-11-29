package nametrics_platform

import (
	"context"
	"time"

	"nasa/nalog"
)

// ControllerOptions 将同一部署的权威、采集发布者和 Grafana 调和器绑定到一条独立的运行链。
type ControllerOptions struct {
	Authority         Authority
	Discovery         *DiscoveryPlan
	Grafana           *GrafanaReconciler
	Prometheus        *PrometheusPublisher
	ReconcileInterval time.Duration
	Required          bool
}

// Controller 串行调和单个部署的采集、看板和告警资源，使用调用方提供的权威与客户端。
type Controller struct {
	authority  Authority
	discovery  DiscoveryPlan
	grafana    GrafanaReconciler
	prometheus *PrometheusPublisher
	interval   time.Duration
	required   bool
	slot       chan struct{}
	logGate    *nalog.EventGate
}

// NewController 业务作用：在统一写入权威下固定采集方式和 Grafana 调和顺序。
// 参数说明：
// - options：同一部署和物理权威的发现计划、Grafana 调和器、所选模式的发布者和调和策略。
// 返回：无外部副作用的控制器，发现绑定、权威、租约预算或调和周期矛盾时拒绝。
func NewController(options ControllerOptions) (*Controller, error) {
	if options.ReconcileInterval == 0 {
		options.ReconcileInterval = 30 * time.Second
	}
	if options.Authority == nil || options.Authority.scope() == nil || options.Discovery == nil || options.Discovery.state == nil ||
		options.Grafana == nil || !sameAuthority(options.Authority, options.Grafana.authority) ||
		*options.Authority.scope() != *options.Discovery.state.scope ||
		!validMilliseconds(options.ReconcileInterval, 5*time.Second, 300*time.Second) {
		return nil, ErrInvalid
	}
	mode := options.Discovery.state.options.Mode
	if mode == DiscoveryDockerDNS {
		if options.Prometheus == nil || options.Prometheus.discovery != options.Discovery.state ||
			!sameAuthority(options.Authority, options.Prometheus.authority) {
			return nil, ErrInvalid
		}
	} else if options.Prometheus != nil {
		return nil, ErrInvalid
	}
	if kube, ok := options.Authority.(*KubernetesAuthority); ok {
		if time.Duration(kube.state.seconds)*time.Second < 3*options.ReconcileInterval ||
			mode == DiscoveryKubernetes && kube.state.namespace != options.Discovery.state.options.Namespace {
			return nil, ErrInvalid
		}
	} else if mode == DiscoveryKubernetes {
		return nil, ErrInvalid
	}
	var publisher *PrometheusPublisher
	if options.Prometheus != nil {
		frozen := *options.Prometheus
		publisher = &frozen
	}
	return &Controller{
		authority:  options.Authority.freeze(),
		discovery:  *options.Discovery,
		grafana:    *options.Grafana,
		prometheus: publisher,
		interval:   options.ReconcileInterval,
		required:   options.Required,
		slot:       make(chan struct{}, 1),
		logGate:    nalog.NewEventGate(30 * time.Second),
	}, nil
}

// sameAuthority 业务作用：确认两条资源写入链共用原始锁或原始租约持有者，排除同范围的独立占有者。
// 参数说明：
// - left：控制器准备使用的权威。
// - right：资源写入者已经冻结的权威。
// 返回：两者引用同一非空权威状态时成立。
func sameAuthority(left, right Authority) bool {
	switch original := left.(type) {
	case *FileAuthority:
		other, ok := right.(*FileAuthority)
		return ok && original != nil && other != nil && original.state != nil && original.state == other.state
	case *KubernetesAuthority:
		other, ok := right.(*KubernetesAuthority)
		return ok && original != nil && other != nil && original.state != nil && original.state == other.state
	default:
		return false
	}
}

// Reconcile 业务作用：复验权威并先落实采集发现，再调和 Grafana 资源。
// 参数说明：
// - ctx：覆盖排队、权威获取和本轮全部外部动作的生命周期。
// 返回：本轮真实确认后成功，失权或任一步失败时停止余下动作。
func (c *Controller) Reconcile(ctx context.Context) error {
	if c == nil || c.slot == nil || ctx == nil {
		return ErrInvalid
	}
	select {
	case c.slot <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() {
		<-c.slot
	}()
	// 先确认本部署仍持有原权威，争用者不能创建采集资源或访问 Grafana。
	if kube, ok := c.authority.(*KubernetesAuthority); ok {
		if err := kube.Acquire(ctx); err != nil {
			return err
		}
	} else if err := c.authority.guard(ctx, func(ctx context.Context) error {
		return ctx.Err()
	}); err != nil {
		return err
	}
	// 先让对应的发现资源取得确认，避免在采集入口未落实时继续发布依赖它的看板和规则。
	switch c.discovery.state.options.Mode {
	case DiscoveryKubernetes:
		if err := c.authority.(*KubernetesAuthority).ReconcilePodMonitor(ctx, &c.discovery); err != nil {
			return err
		}
	case DiscoveryDockerDNS:
		if _, err := c.prometheus.Publish(ctx); err != nil {
			return err
		}
	}
	return c.grafana.Reconcile(ctx)
}

// Run 业务作用：立即开始调和并按周期串行推进，将平台故障保留在独立控制器内。
// 参数说明：
// - ctx：控制器生命周期，取消后排干本轮动作并退出。
// 返回：正常取消成功；required 模式首次失败返回原错误，可选模式继续下轮调和。
func (c *Controller) Run(ctx context.Context) error {
	if c == nil || c.slot == nil || ctx == nil {
		return ErrInvalid
	}
	logger := nalog.For("nametrics-platform")
	tick := time.NewTicker(c.interval)
	defer tick.Stop()
	for ctx.Err() == nil {
		err := c.Reconcile(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			// 失败只影响本控制面。日志使用固定事件字段，避免传播凭据或远程响应内容。
			if event := c.logGate.Failure(); event.Emit {
				logger.WarnContext(ctx, "平台观测资源尚未收敛", "event", "platform_reconcile_failed", "suppressed", event.Suppressed)
			}
			if c.required {
				return err
			}
		} else if event := c.logGate.Recovery(); event.Emit {
			logger.InfoContext(ctx, "平台观测资源已收敛", "event", "platform_reconcile_recovered", "suppressed", event.Suppressed)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
	return nil
}
