package nagrpc

import (
	"context"

	"google.golang.org/grpc"

	"nasa/nadisc"
)

// ObservedDiscoveryOptions 固定共享发现的提交策略。
type ObservedDiscoveryOptions struct {
	Strict bool // 禁止使用查询失败后的宽限证据。
}

type discoveryObservationSource struct {
	connection *nadisc.Connection
	options    ObservedDiscoveryOptions
}

type discoveryObservationEndpoint struct {
	host string
	port uint16
}

type discoveryObservationSet struct {
	watch      *nadisc.Watch
	snapshot   nadisc.Snapshot
	candidates []DiscoveryCandidate
	identities map[discoveryObservationEndpoint]string
	strict     bool
}

type discoveryObservationSelection struct {
	watch     *nadisc.Watch
	candidate nadisc.Candidate
	strict    bool
}

// NewObservedDiscoveryClient 业务作用：把同一个具名服务观察接入 gRPC 的安全建连及发送前资格复验。
// 参数说明：
// - source：宿主持有的明确发现连接，可与其它业务协议共享。
// - service：该来源内的固定逻辑服务名。
// - options：本地调用总预算和连接池的信任配置。
// - policy：是否在查询失败后禁止故障宽限。
// 返回：可直接供生成客户端使用的受管连接接口。构造时不联网，关闭不关闭共享发现来源。
func NewObservedDiscoveryClient(source *nadisc.Connection, service string, options DiscoveryClientOptions, policy ObservedDiscoveryOptions) (*DiscoveryClient, error) {
	if source == nil {
		return nil, ErrDiscoveryClientOptions
	}
	return newDiscoveryClient(nil, &discoveryObservationSource{
		connection: source,
		options:    policy,
	}, service, options)
}

// resolve 业务作用：把同一共享观察投影为 gRPC 候选，保留原地址和协议元数据对应的选择身份。
// 参数说明：
// - ctx：本次调用的原总预算。
// - service：在来源中使用的同一个逻辑服务名。
// 返回：候选、原观察和身份目录。查询失败或超限时就地释放可得的观察需求。
func (s *discoveryObservationSource) resolve(ctx context.Context, service string) (*discoveryObservationSet, error) {
	watch, err := s.connection.Observe(ctx, service)
	if err != nil {
		return nil, err
	}
	view, err := watch.Snapshot(ctx, s.options.Strict)
	if err != nil {
		watch.Close()
		return nil, err
	}
	instances := view.Instances()
	if len(instances) > maxDiscoveryCandidates {
		watch.Close()
		return nil, ErrDiscoveryLookup
	}
	result := &discoveryObservationSet{
		watch:      watch,
		snapshot:   view,
		candidates: make([]DiscoveryCandidate, 0, len(instances)),
		identities: make(map[discoveryObservationEndpoint]string, len(instances)),
		strict:     s.options.Strict,
	}
	for _, instance := range instances {
		result.candidates = append(result.candidates, DiscoveryCandidate{
			Instance: DiscoveryInstance{
				Host:     instance.Host,
				Port:     instance.Port,
				Metadata: instance.Metadata,
			},
			Healthy: instance.Healthy,
			Enabled: instance.Enabled,
			Weight:  instance.Weight,
		})
		result.identities[discoveryObservationEndpoint{
			host: instance.Host,
			port: instance.Port,
		}] = instance.ID
	}
	return result, nil
}

// selectCandidate 业务作用：从同一观察为本次选定地址取得完整候选资格，避免裸地址绕过元数据变更。
// 参数说明：
// - instance：本次原选择结果，按规范端点索引回原实例。
// 返回：保留原观察与资格的调用材料。资格缺失时拒绝，建连后还须再次提交复验。
func (s *discoveryObservationSet) selectCandidate(instance DiscoveryInstance) (*discoveryObservationSelection, error) {
	candidate, exists := s.member(instance)
	if !exists {
		return nil, ErrDiscoveryLookup
	}
	return &discoveryObservationSelection{
		watch:     s.watch,
		candidate: candidate,
		strict:    s.strict,
	}, nil
}

// member 业务作用：为 gRPC 投影取回同一快照中完整的可发送成员。
// 参数说明：
// - instance：已投影的原注册主机和主端口。
// 返回：同一观察中的原成员资格。未知或当前不可承载流量的成员不产生凭据。
func (s *discoveryObservationSet) member(instance DiscoveryInstance) (nadisc.Candidate, bool) {
	id := s.identities[discoveryObservationEndpoint{
		host: instance.Host,
		port: instance.Port,
	}]
	return s.snapshot.Candidate(id)
}

// retireMissing 业务作用：根据仍是当前的完整结果撤销池中失去资格的通道和退避记录。
// 参数说明：
// - ctx：原调用的观察和维护预算。
// - pool：只服务这个逻辑发现来源的实际连接池。
// - allowed：该次完整观察中的所有可接流身份。
// 返回：过期或遇到查询失败时不改池。被撤销的空闲通道实际关闭，在途借用继续完成。
func (s *discoveryObservationSet) retireMissing(ctx context.Context, pool *discoveryPoolState, allowed map[discoveryInstanceID]nadisc.Candidate) {
	var closing []*grpc.ClientConn
	_ = s.watch.SubmitSnapshotIfCurrent(ctx, s.snapshot, func() error {
		// 先在原观察资格内撤销复用，退出保护范围后才进行物理关闭。
		closing = pool.retireUnobserved(allowed)
		return nil
	})
	for _, conn := range closing {
		pool.closeConnection(conn)
	}
}

// retainForDial 业务作用：把当前候选的查询需求续持给独立共享拨号，使等待者取消与真实握手解耦。
// 参数说明：
// - ctx：独立拨号任务的原共享期限。
// 返回：只引用同一原槽、候选和策略的拨号观察。失去原观察资格时拒绝接手。
func (s *discoveryObservationSelection) retainForDial(ctx context.Context) (*discoveryObservationSelection, error) {
	watch, err := s.watch.Retain(ctx)
	if err != nil {
		return nil, err
	}
	return &discoveryObservationSelection{
		watch:     watch,
		candidate: s.candidate,
		strict:    s.strict,
	}, nil
}
