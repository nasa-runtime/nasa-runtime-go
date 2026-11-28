package napp

import (
	"context"
	"time"

	"nasa/nadisc"
)

type restDiscoveryProvider struct {
	resource Handle[nadisc.Provider]
}

type restDiscoveryWaiter struct {
	restDiscoveryProvider
	timeout time.Duration
	streams int
}

// borrowRESTDiscovery 业务作用：从明确依赖借用原发现能力，保留该来源的完整观察和可选长等待。
// 参数说明：
// - ctx：启动中的实际查看期限。
// - scope：本命名客户端原初始化作用域。
// - source：组件和资源的确切名称。
// 返回：每个查询或变更等待都持有原借用的提供者；查错类型或当前资源缺失时拒绝。
func borrowRESTDiscovery(ctx context.Context, scope *Scope, source RESTDiscoveryResource) (nadisc.Provider, error) {
	resource, err := Lookup[nadisc.Provider](scope, source.Owner, source.Name)
	if err != nil {
		return nil, err
	}
	borrowed := restDiscoveryProvider{resource: resource}
	var provider nadisc.Provider = borrowed
	err = resource.Use(ctx, func(original nadisc.Provider) error {
		if waiter, ok := original.(nadisc.ChangeWaiter); ok {
			wrapped := restDiscoveryWaiter{
				restDiscoveryProvider: borrowed,
				timeout:               waiter.ChangeWaitTimeout(),
				streams:               1,
			}
			if streams, ok := original.(interface{ ChangeWaitStreams() int }); ok {
				wrapped.streams = streams.ChangeWaitStreams()
			}
			provider = wrapped
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return provider, nil
}

// Observe 业务作用：从冻结的原发现源取得本轮完整证据，并在真实读取退出后才归还资源。
// 参数说明：
// - ctx：发现连接本轮的原预算。
// - service：当前实际请求选择的逻辑服务。
// 返回：原来源的完整快照或原错误。
func (p restDiscoveryProvider) Observe(ctx context.Context, service string) (nadisc.ProviderSnapshot, error) {
	var snapshot nadisc.ProviderSnapshot
	err := p.resource.Use(ctx, func(provider nadisc.Provider) error {
		var err error
		snapshot, err = provider.Observe(ctx, service)
		return err
	})
	return snapshot, err
}

// ChangeWaitTimeout 业务作用：提供准备时从原发现来源固定的实际变更等待预算。
// 参数说明: 无。
// 返回：原声明的期限，零值使用轮询。
func (p restDiscoveryWaiter) ChangeWaitTimeout() time.Duration {
	return p.timeout
}

// ChangeWaitStreams 业务作用：保留原发现源一次观察需要的长等待流数量。
// 参数说明: 无。
// 返回：原来源声明的流数；来源省略时为一。
func (p restDiscoveryWaiter) ChangeWaitStreams() int {
	return p.streams
}

// AwaitChanges 业务作用：利用原来源的变更提示刷新完整观察，并让真实等待仍持有原资源。
// 参数说明：
// - ctx：发现连接本轮等待使用的取消和期限。
// - service：此前完整查询针对的原逻辑服务。
// - cursor：由同一来源交付的原游标。
// 返回：原等待结果；退役后拒绝开始新的外部等待。
func (p restDiscoveryWaiter) AwaitChanges(ctx context.Context, service, cursor string) error {
	return p.resource.Use(ctx, func(provider nadisc.Provider) error {
		return provider.(nadisc.ChangeWaiter).AwaitChanges(ctx, service, cursor)
	})
}
