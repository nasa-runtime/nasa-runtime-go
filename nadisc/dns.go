package nadisc

import (
	"context"
	"maps"
	"net"
	"net/netip"
	"slices"
	"strconv"
)

const (
	MaxDNSBindings  = 256
	MaxDNSAddresses = 1024
)

// DNSResolver 对显式主机提供单轮 A/AAAA 地址解析。
type DNSResolver interface {
	// LookupIPAddr 业务作用：根据原期限解析已授权的绝对主机名。
	// 参数说明：
	// - ctx：原查询预算及取消。
	// - host：显式配置并已规范化的绝对 DNS 名称。
	// 返回：完整地址结果或错误。实现保留原实际查询直至结束，调用返回后不修改结果。
	LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error)
}

// DNSTarget 固定一个服务的地址来源及业务端口。
type DNSTarget struct {
	Host string
	Port uint16
}

// DNSProvider 按冻结服务绑定交付独立地址证据。
type DNSProvider struct {
	resolver DNSResolver
	bindings map[string]DNSTarget
}

// NewDNSProvider 业务作用：冻结服务别名、唯一 DNS 目标与端口，不让调用方按未声明名字查找。
// 参数说明：
// - resolver：并发安全的查询实现，空值采用 Go 的严格系统解析配置。
// - bindings：明确授权的服务表，最多 MaxDNSBindings 项，调用返回前不得并发修改。
// 返回：配置整体合法时返回地址 provider。无效主机、别名、端口或容量拒绝，不提前查询。
func NewDNSProvider(resolver DNSResolver, bindings map[string]DNSTarget) (*DNSProvider, error) {
	if len(bindings) == 0 || len(bindings) > MaxDNSBindings {
		return nil, ErrConfig
	}
	if resolver == nil {
		resolver = &net.Resolver{
			PreferGo:     true,
			StrictErrors: true,
		}
	}
	frozen := make(map[string]DNSTarget, len(bindings))
	for service, target := range bindings {
		host, ok := canonicalMemberHost(target.Host)
		if !ok || target.Port == 0 || !validLocalService(service) {
			return nil, ErrConfig
		}
		target.Host = host
		frozen[service] = target
	}
	return &DNSProvider{
		resolver: resolver,
		bindings: frozen,
	}, nil
}

// Observe 业务作用：读取单服务地址证据，排序去重并保留冻结的业务端口。
// 参数说明：
// - ctx：共享观察中的实际查询期限。
// - service：已授权的服务别名。
// 返回：可用于地址选路的完整集合。解析失败或没有地址时返回暂不可用；非法地址拒绝整份结果。
func (p *DNSProvider) Observe(ctx context.Context, service string) (ProviderSnapshot, error) {
	if p == nil || p.resolver == nil || ctx == nil || !validLocalService(service) {
		return ProviderSnapshot{}, ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return ProviderSnapshot{}, err
	}
	target, exists := p.bindings[service]
	if !exists {
		// 未授权的逻辑服务不能变成 DNS 目标，避免绕过冻结的服务范围。
		return ProviderSnapshot{}, ErrAuthority
	}
	if _, err := netip.ParseAddr(target.Host); err == nil {
		return resolvedDNSAddresses(target, []string{target.Host}), nil
	}
	// 只查询明确配置的绝对名称，解析器的系统 search 列表不能改写目标。
	answers, err := p.resolver.LookupIPAddr(ctx, target.Host+".")
	if cause := ctx.Err(); cause != nil {
		return ProviderSnapshot{}, cause
	}
	if err != nil || len(answers) == 0 {
		return ProviderSnapshot{}, ErrUnavailable
	}
	if len(answers) > MaxDNSAddresses {
		return ProviderSnapshot{}, ErrEvidence
	}
	unique := make(map[string]struct{}, len(answers))
	for _, answer := range answers {
		ip, ok := netip.AddrFromSlice(answer.IP)
		if !ok || answer.Zone != "" || ip.Unmap().IsUnspecified() || ip.Unmap().IsMulticast() {
			// 解析出的地址无法安全用于同一逻辑路由时，拒绝将余下子集冒充完整结果。
			return ProviderSnapshot{}, ErrEvidence
		}
		unique[ip.Unmap().String()] = struct{}{}
	}
	return resolvedDNSAddresses(target, slices.Sorted(maps.Keys(unique))), nil
}

// resolvedDNSAddresses 业务作用：把已校验地址转化为连接可采用的地址证据，区分来源和远端健康事实。
// 参数说明：
// - target：配置固定的业务端口。
// - addresses：已经检查、去重并排序的物理地址。
// 返回：独立成员及 EvidenceAddress。实例 ID 使用规范的地址端口。
func resolvedDNSAddresses(target DNSTarget, addresses []string) ProviderSnapshot {
	instances := make([]Instance, 0, len(addresses))
	portText := strconv.Itoa(int(target.Port))
	for _, host := range addresses {
		instances = append(instances, Instance{
			ID:      net.JoinHostPort(host, portText),
			Host:    host,
			Port:    target.Port,
			Healthy: true,
			Enabled: true,
			Weight:  1,
			Metadata: map[string]string{
				"source": "dns",
			},
		})
	}
	return ProviderSnapshot{
		Instances: instances,
		Evidence:  EvidenceAddress,
	}
}

// Services 业务作用：交付已配置的别名，供宿主查看可查询范围。
// 参数说明: 无。
// 返回：独立字典序列表，未装配时返回 nil。枚举不会触发解析。
func (p *DNSProvider) Services() []string {
	if p == nil {
		return nil
	}
	return slices.Sorted(maps.Keys(p.bindings))
}
