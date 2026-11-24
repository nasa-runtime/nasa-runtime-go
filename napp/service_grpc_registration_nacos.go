package napp

import (
	"context"
	"errors"
	"math"
	"net/netip"
	"time"

	"nasa/nanacos"
)

// NacosGRPCRegistrationOptions 冻结 Nacos 临时实例的发布参数和维护预算。
type NacosGRPCRegistrationOptions struct {
	Service         string
	AdvertiseIP     netip.Addr    // 零值采用监听器的具体 IP；通配监听需要显式值。
	Weight          float64       // 零值由 Nacos 客户端使用 1。
	RenewalInterval time.Duration // 零值为五秒，应小于实际实例租约期限。
	RenewalTimeout  time.Duration // 零值为三秒，续约及必要的恢复登记共用。
	Health          GRPCRegistrationHealthOptions
}

type nacosGRPCRegistration struct {
	client   *nanacos.Client
	weight   float64
	interval time.Duration
	timeout  time.Duration
}

// NewNacosGRPCRegistration 业务作用：把固定 Nacos 命名源接入受管 gRPC 注册、租约续约和健康回查。
// 参数说明：
// - client：宿主创建并保有的固定命名客户端。
// - options：本服务发布的地址、健康策略及原租约预算。
// 返回：可以直接交给 ServiceOptions.GRPCRegistration 的计划。参数越界时拒绝，不提前发布端口或访问 Nacos。
func NewNacosGRPCRegistration(client *nanacos.Client, options NacosGRPCRegistrationOptions) (*GRPCRegistrationOptions, error) {
	if client == nil || options.Service == "" || options.Weight < 0 || math.IsNaN(options.Weight) || math.IsInf(options.Weight, 0) {
		return nil, ErrServicePlan
	}
	var host string
	if options.AdvertiseIP.IsValid() {
		ip := options.AdvertiseIP.Unmap()
		if ip.IsUnspecified() || ip.IsMulticast() || ip.Zone() != "" {
			return nil, ErrServicePlan
		}
		host = ip.String()
	}
	if options.RenewalInterval == 0 {
		options.RenewalInterval = 5 * time.Second
	}
	if options.RenewalTimeout == 0 {
		options.RenewalTimeout = 3 * time.Second
	}
	if options.RenewalInterval < 10*time.Millisecond || options.RenewalInterval > time.Minute ||
		options.RenewalTimeout < 10*time.Millisecond || options.RenewalTimeout > time.Minute {
		return nil, ErrServicePlan
	}
	provider := &nacosGRPCRegistration{
		client:   client,
		weight:   options.Weight,
		interval: options.RenewalInterval,
		timeout:  options.RenewalTimeout,
	}
	if _, err := prepareGRPCRegistrationHealth(provider, &options.Health); err != nil {
		return nil, err
	}
	return &GRPCRegistrationOptions{
		Provider:      provider,
		Service:       options.Service,
		AdvertiseHost: host,
		Health:        &options.Health,
	}, nil
}

// Register 业务作用：在 Nacos 发布框架持有的具体 IP、实际 gRPC 端口和协议元数据。
// 参数说明：
// - ctx：原启动或租约恢复的固定剩余预算。
// - registration：框架冻结的完整实例身份。
// 返回：Nacos 确认后返回 nil，未确认时原实际动作仍可能影响该实例。
func (p *nacosGRPCRegistration) Register(ctx context.Context, registration GRPCRegistration) error {
	address, err := nacosRegistrationAddress(registration)
	if err != nil {
		return err
	}
	return p.client.Register(ctx, registration.Service, nanacos.Registration{
		Address:  address,
		Weight:   p.weight,
		Metadata: registration.Endpoint.Metadata(),
	})
}

// Deregister 业务作用：在相同命名作用域撤销原 gRPC 实例的可发现资格。
// 参数说明：
// - ctx：应用原剩余摘流预算。
// - registration：先前发布的原实例身份。
// 返回：确定注销或确定缺席时成功，无法确认时保留远端摘流失败。
func (p *nacosGRPCRegistration) Deregister(ctx context.Context, registration GRPCRegistration) error {
	address, err := nacosRegistrationAddress(registration)
	if err != nil {
		return err
	}
	return p.client.Deregister(ctx, registration.Service, address)
}

// RegistrationHealthy 业务作用：确认原地址仍以冻结的协议身份参与同作用域的流量候选。
// 参数说明：
// - ctx：当前回查期限。
// - registration：先前发布的原实例、TLS 模式及 authority。
// 返回：地址与固定协议元数据均匹配时为 true，确认实例缺席或协议事实失配时为 false。查询异常作为错误返回。
func (p *nacosGRPCRegistration) RegistrationHealthy(ctx context.Context, registration GRPCRegistration) (bool, error) {
	address, err := nacosRegistrationAddress(registration)
	if err != nil {
		return false, err
	}
	instances, err := p.client.Discover(ctx, registration.Service)
	if err != nil {
		return false, err
	}
	for _, instance := range instances {
		if instance.Address != address || !instance.Ephemeral {
			continue
		}
		for key, expected := range registration.Endpoint.Metadata() {
			if found, exists := instance.Metadata[key]; !exists || found != expected {
				// 同地址的其它协议实参不能作为原 gRPC 实例仍可路由的证据。
				return false, nil
			}
		}
		return true, nil
	}
	return false, nil
}

// renewLease 业务作用：只续约原注册，在权威确认已缺席时才使用原完整身份恢复发布。
// 参数说明：
// - parent：应用注册任务所属的运行期取消。
// - registration：保持不变的原地址、逻辑服务和协议身份。
// 返回：续约或恢复轮次完成时成功，外部错误等待后续回查或续约。停机时保留原任务栈直至真实调用退出。
func (r *serviceGRPCRegistration) renewLease(parent context.Context, registration GRPCRegistration) error {
	if !r.registrationActive(parent) {
		// 应用失去接流资格后不能发出下一次续约。
		return context.Canceled
	}
	ctx, cancel := context.WithTimeout(parent, r.lease.timeout)
	defer cancel()
	address, err := nacosRegistrationAddress(registration)
	if err != nil {
		return err
	}
	err = r.lease.client.Renew(ctx, registration.Service, address)
	if !r.registrationActive(parent) {
		return context.Canceled
	}
	if !errors.Is(err, nanacos.ErrInstanceMissing) && !errors.Is(err, nanacos.ErrServiceMissing) {
		// 已确认续约只延长存活，网络和权限失败都不能授权重新写入原实例。
		return nil
	}
	if err := r.observeRegistrationMissing(); err != nil {
		return err
	}
	if !r.registrationActive(ctx) {
		// 停机或耗尽续约预算后，确认缺席也不能授权迟到的恢复登记。
		return nil
	}
	// 只有确认原实例缺席后重新提交四个协议事实，避免把未知续约当成全量更新许可。
	err = r.lease.Register(ctx, registration)
	if !r.registrationActive(parent) {
		return context.Canceled
	}
	if err != nil || ctx.Err() != nil {
		return nil
	}
	return r.readiness.Observe(DependencyReady, ReadinessHealthy)
}

// nacosRegistrationAddress 业务作用：从受管监听事实和显式对外地址投影 Nacos 实例身份。
// 参数说明：
// - registration：同时携带对外主机和实际端口的冻结注册事实。
// 返回：确定 IP 与实际端口，非 IP 主机拒绝，不隐式解析 DNS。
func nacosRegistrationAddress(registration GRPCRegistration) (netip.AddrPort, error) {
	ip, err := netip.ParseAddr(registration.Host)
	if err != nil || registration.Endpoint.Address.Port() == 0 {
		return netip.AddrPort{}, ErrGRPCRegistration
	}
	return netip.AddrPortFrom(ip.Unmap(), registration.Endpoint.Address.Port()), nil
}
