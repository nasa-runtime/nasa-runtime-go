package httpclient

import (
	"context"
	"net/http"

	"nasa/nadisc"
)

// ObservationOptions 固定共享发现内的默认实例协议和故障宽限策略。
type ObservationOptions struct {
	HTTPS  bool // 显式服务和 lb 请求默认使用 HTTPS。作为服务解释的普通 URL 保留原协议。
	Strict bool // 拒绝查询失败后的旧候选。
}

type observedSource struct {
	connection *nadisc.Connection
	options    ObservationOptions
}

type observedSet struct {
	watch      *nadisc.Watch
	snapshot   nadisc.Snapshot
	instances  []Instance
	identities map[Instance]string
	strict     bool
}

type observedSelection struct {
	watch     *nadisc.Watch
	candidate nadisc.Candidate
	strict    bool
}

// NewObservedClient 业务作用：让同一个 HTTP 客户端复用固定发现连接，在实际传输前复验原候选。
// 参数说明：
// - config：HTTP 请求总预算、容量和普通 URL 解释策略。
// - transport：由宿主持有的并发安全共享传输。
// - source：唯一、明确选定的共享发现连接，应用负责其关闭。
// - options：显式内部请求的默认协议和观察策略。
// 返回：尚未发出网络请求的客户端。普通 URL 和强制外部入口保留原规则。关闭 HTTP 客户端不关闭共享观察源。
func NewObservedClient(config Config, transport http.RoundTripper, source *nadisc.Connection, options ObservationOptions) (*Client, error) {
	if source == nil {
		return nil, ErrConfig
	}
	return newClient(config, transport, nil, &observedSource{
		connection: source,
		options:    options,
	}, false)
}

// NewOwnedObservedClient 业务作用：为共享发现的真实候选复验装配独立标准 HTTP 池。
// 参数说明：
// - config：原 HTTP 请求总预算、容量和目标解释策略。
// - transport：自有连接池预算。
// - source：唯一借用的原发现连接，仍由来源所在的宿主关闭。
// - options：观察失败和实例连接协议策略。
// 返回：未拨号的自有客户端；关闭只归还其 HTTP 责任和自有池，原来源可由其它客户端继续使用。
func NewOwnedObservedClient(config Config, transport TransportConfig, source *nadisc.Connection, options ObservationOptions) (*Client, error) {
	if source == nil {
		return nil, ErrConfig
	}
	return newOwnedClient(config, transport, nil, &observedSource{
		connection: source,
		options:    options,
	}, nil, false)
}

// resolve 业务作用：在最初业务期限内读取所选来源，保留每个 HTTP 投影对应的原实例身份。
// 参数说明：
// - ctx：原 HTTP 总期限。
// - service：在固定来源中查找的逻辑服务。
// - limit：单次 HTTP 调用允许的最大候选量。
// 返回：完整实例投影及一个观察需求。读取失败或超限就地归还，成功由原调用归还。
func (s *observedSource) resolve(ctx context.Context, service string, limit int) (*observedSet, error) {
	watch, err := s.connection.Observe(ctx, service)
	if err != nil {
		return nil, err
	}
	view, err := watch.Snapshot(ctx, s.options.Strict)
	if err != nil {
		watch.Close()
		return nil, err
	}
	members := view.Instances()
	if len(members) > limit {
		watch.Close()
		return nil, ErrDiscovery
	}
	result := &observedSet{
		watch:      watch,
		snapshot:   view,
		instances:  make([]Instance, 0, len(members)),
		identities: make(map[Instance]string, len(members)),
		strict:     s.options.Strict,
	}
	for _, member := range members {
		instance := Instance{
			Host:    member.Host,
			Port:    member.Port,
			HTTPS:   s.options.HTTPS,
			Healthy: member.Healthy,
			Enabled: member.Enabled,
			Weight:  member.Weight,
		}
		result.instances = append(result.instances, instance)
		result.identities[instance] = member.ID
	}
	return result, nil
}

// selectCandidate 业务作用：为 HTTP 选中的成员保留完整原候选，传输不能按同一物理地址猜测资格。
// 参数说明：
// - instance：通过本次 HTTP 流量过滤及选择的成员投影。
// 返回：绑定同一个观察与原候选的提交凭据，候选缺失时拒绝。
func (s *observedSet) selectCandidate(instance Instance) (*observedSelection, error) {
	candidate, exists := s.snapshot.Candidate(s.identities[instance])
	if !exists {
		return nil, ErrDiscovery
	}
	return &observedSelection{
		watch:     s.watch,
		candidate: candidate,
		strict:    s.strict,
	}, nil
}
