package napp

import (
	"context"
	"net"
	"strconv"
	"time"

	"nasa/nabase/httpclient"
	"nasa/nadisc"
)

// validateServices 业务作用：复核启用客户端的静态和 DNS 边界，防止错误主机变成实际拨号或系统查询。
// 参数说明: 无。
// 返回：来源形状、端口与部署容量同时合法时成功，不发起解析。
func (s restClientSpec) validateServices() error {
	switch s.provider {
	case "static":
		if len(s.services) > nadisc.MaxStaticServices {
			return ErrRESTClientPlan
		}
	case "dns":
		if len(s.services) == 0 || len(s.services) > nadisc.MaxDNSBindings {
			return ErrRESTClientPlan
		}
	}
	for _, entries := range s.services {
		if len(entries) > 128 || s.provider == "dns" && len(entries) != 1 {
			return ErrRESTClientPlan
		}
		for _, entry := range entries {
			if _, ok := nadisc.CanonicalHost(entry.host); !ok || entry.port == 0 {
				return ErrRESTClientPlan
			}
		}
	}
	return nil
}

// open 业务作用：按冻结提供者构造标准 HTTP 池，并为自有发现保留可独立排干的真实责任。
// 参数说明：
// - ctx：原应用启动期限。
// - scope：本次组件的原依赖目录。
// - resolver：仅 DNS 模式使用的显式解析器。
// - custom：自定义来源选定的确切资源身份。
// 返回：准备完成的客户端及确切的发现关闭责任；任何部分失败均不发布客户端。
func (s restClientSpec) open(ctx context.Context, scope *Scope, resolver nadisc.DNSResolver, custom RESTDiscoveryResource) (applicationRESTConnection, error) {
	if s.provider == "external" {
		client, err := openRESTClient(s.options)
		return applicationRESTConnection{client: client}, err
	}
	var provider nadisc.Provider
	var err error
	if s.provider == "custom" {
		provider, err = borrowRESTDiscovery(ctx, scope, custom)
	} else {
		provider, err = s.localDiscovery(resolver)
	}
	if err != nil {
		return applicationRESTConnection{}, err
	}
	source, err := nadisc.NewConnection(s.name, provider, nadisc.ConnectionOptions{
		PollInterval: 2 * time.Second,
		MaxServices:  min(s.options.HTTP.MaxServices, 4096),
	})
	if err != nil {
		return applicationRESTConnection{}, ErrRESTClientPlan
	}
	client, err := httpclient.NewOwnedObservedClient(s.options.HTTP, s.options.Transport, source, httpclient.ObservationOptions{Strict: true})
	if err != nil {
		// HTTP 未发布，独占的发现不能遗留为无人回收的观察来源。
		_ = source.Close(ctx)
		return applicationRESTConnection{}, ErrRESTClientPlan
	}
	return applicationRESTConnection{
		client:    client,
		discovery: source,
	}, nil
}

// localDiscovery 业务作用：在不联网的准备阶段为一个客户端装配无歧义的静态表或 DNS 绑定。
// 参数说明：
// - resolver：仅 DNS 模式使用的可选固定解析器。
// 返回：实际发现提供者；未配置、端点重复或底层证据容量拒绝时保持应用关闭。
func (s restClientSpec) localDiscovery(resolver nadisc.DNSResolver) (nadisc.Provider, error) {
	if s.provider == "dns" {
		bindings := make(map[string]nadisc.DNSTarget, len(s.services))
		for name, endpoint := range s.services {
			bindings[name] = nadisc.DNSTarget{
				Host: endpoint[0].host,
				Port: endpoint[0].port,
			}
		}
		provider, err := nadisc.NewDNSProvider(resolver, bindings)
		if err != nil {
			return nil, ErrRESTClientPlan
		}
		return provider, nil
	}
	members := make(map[string][]nadisc.Instance, len(s.services))
	for name, values := range s.services {
		instances := make([]nadisc.Instance, 0, len(values))
		for _, value := range values {
			host, _ := nadisc.CanonicalHost(value.host)
			instances = append(instances, nadisc.Instance{
				ID:      net.JoinHostPort(host, strconv.Itoa(int(value.port))),
				Host:    host,
				Port:    value.port,
				Healthy: true,
				Enabled: true,
				Weight:  1,
			})
		}
		members[name] = instances
	}
	provider, err := nadisc.NewStaticProvider(members)
	if err != nil {
		return nil, ErrRESTClientPlan
	}
	return provider, nil
}
