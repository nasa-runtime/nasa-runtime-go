package nanacos

import (
	"context"
	"errors"
	"maps"

	"nasa/nadisc"
)

// Provider 把显式绑定的服务映射到固定 Nacos 命名客户端。
type Provider struct {
	client   *Client
	services map[string]string
}

// NewProvider 业务作用：为共享发现运行时冻结允许查询的服务别名和唯一 Nacos 源。
// 参数说明：
// - client：已经固定命名空间、分组和集群的命名客户端。
// - services：逻辑别名到未分组 Nacos 服务名的授权映射，返回前不得并发修改。
// 返回：映射的独立副本，非法别名、来源或容量拒绝。构造不执行远端查询。
func NewProvider(client *Client, services map[string]string) (*Provider, error) {
	if client == nil || client.http == nil || len(services) == 0 || len(services) > 4096 {
		return nil, ErrConfig
	}
	for alias, name := range services {
		if !validName(alias, 512) || !validName(name, 512) {
			return nil, ErrConfig
		}
	}
	return &Provider{
		client:   client,
		services: maps.Clone(services),
	}, nil
}

// Observe 业务作用：取得已授权服务的完整可见实例事实，供共享观察在提交前复验。
// 参数说明：
// - ctx：原观察轮次的请求期限。
// - service：之前冻结的逻辑服务别名。
// 返回：后端健康证据及 Nacos Client OpenAPI 对当前身份可见的完整集合，可能为空。权限不足与不完整证据会撤回旧路由，暂时不可用按原错误返回。
func (p *Provider) Observe(ctx context.Context, service string) (nadisc.ProviderSnapshot, error) {
	if p == nil || p.client == nil {
		return nadisc.ProviderSnapshot{}, nadisc.ErrAuthority
	}
	name, exists := p.services[service]
	if !exists {
		// 未绑定的名称没有访问资格，不尝试原样查询同名的远端服务。
		return nadisc.ProviderSnapshot{}, nadisc.ErrAuthority
	}
	observed, err := p.client.readInstances(ctx, name)
	switch {
	case errors.Is(err, ErrTokenUnavailable):
		// 令牌来源暂时失联还未形成 Nacos 拒绝授权的事实。
		return nadisc.ProviderSnapshot{}, nadisc.ErrUnavailable
	case errors.Is(err, ErrAuthentication):
		// 实际凭据不再具备读权限时，旧观察也不能继续授权发送。
		return nadisc.ProviderSnapshot{}, nadisc.ErrAuthority
	case errors.Is(err, ErrResponse):
		return nadisc.ProviderSnapshot{}, nadisc.ErrEvidence
	case err != nil:
		return nadisc.ProviderSnapshot{}, err
	}
	instances := make([]nadisc.Instance, 0, len(observed))
	for _, item := range observed {
		instances = append(instances, nadisc.Instance{
			ID:       item.Address.String(),
			Host:     item.Address.Addr().String(),
			Port:     item.Address.Port(),
			Healthy:  item.healthy,
			Enabled:  item.enabled,
			Weight:   item.Weight,
			Metadata: item.Metadata,
		})
	}
	return nadisc.ProviderSnapshot{
		Instances: instances,
		Evidence:  nadisc.EvidenceBackendHealth,
	}, nil
}
