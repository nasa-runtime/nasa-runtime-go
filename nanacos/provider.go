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
	services map[string]ServiceBinding
}

// ServiceBinding 为读侧服务别名选择一个原 Nacos 服务及可选集群。
type ServiceBinding struct {
	Name    string
	Cluster string // 空值查询同一服务的全部集群。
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
	bindings := make(map[string]ServiceBinding, len(services))
	for alias, name := range services {
		bindings[alias] = ServiceBinding{
			Name:    name,
			Cluster: client.cluster,
		}
	}
	return freezeProvider(client, bindings)
}

// NewScopedProvider 业务作用：在同一命名权威内为每个只读别名选择独立服务和实际集群范围。
// 参数说明：
// - client：固定各入口、命名空间、分组及认证预算的原客户端。
// - services：已获授权的别名和服务绑定，构造返回前不得并发修改。
// 返回：冻结后的发现提供者。未知、超限或歧义范围拒绝，构造不访问网络或授予注册权。
func NewScopedProvider(client *Client, services map[string]ServiceBinding) (*Provider, error) {
	if client == nil || client.http == nil || len(services) == 0 || len(services) > 1024 {
		return nil, ErrConfig
	}
	return freezeProvider(client, maps.Clone(services))
}

// freezeProvider 业务作用：验证原别名和读取范围，避免将多值集群或其它服务解释为同一授权。
// 参数说明：
// - client：调用方已经核验的原命名客户端。
// - bindings：构造阶段独占的已复制授权目录。
// 返回：全组校验成功时交付提供者，一个非法绑定拒绝整体。
func freezeProvider(client *Client, bindings map[string]ServiceBinding) (*Provider, error) {
	for alias, scope := range bindings {
		if !validName(alias, 512) || !validName(scope.Name, 512) || scope.Cluster != "" && !validName(scope.Cluster, 128) {
			return nil, ErrConfig
		}
	}
	return &Provider{
		client:   client,
		services: bindings,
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
	scope, exists := p.services[service]
	if !exists {
		// 未绑定的名称没有访问资格，不尝试原样查询同名的远端服务。
		return nadisc.ProviderSnapshot{}, nadisc.ErrAuthority
	}
	observed, err := p.client.readInstances(ctx, scope.Name, scope.Cluster)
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
