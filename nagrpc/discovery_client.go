package nagrpc

import (
	"context"
	"errors"
	"maps"
	"math"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"google.golang.org/grpc"

	"nasa/nadisc"
)

const maxDiscoveryCandidates = 1024

var (
	ErrDiscoveryClientOptions = errors.New("nagrpc: invalid managed discovery client options")
	ErrDiscoveryClientClosed  = errors.New("nagrpc: managed discovery client closed")
	ErrDiscoveryLookup        = errors.New("nagrpc: current discovery data unavailable")
	ErrNoDiscoveryCandidates  = errors.New("nagrpc: no eligible discovery candidates")
)

// DiscoveryCandidate 表达提供者可供接收业务的一项完整实例事实。
type DiscoveryCandidate struct {
	Instance DiscoveryInstance
	Healthy  bool
	Enabled  bool
	Weight   float64
}

// DiscoveryProvider 持有同一逻辑服务的查询及提交权威。
type DiscoveryProvider interface {
	// Discover 业务作用：在本次原预算内提供所选逻辑服务的当前实例事实。
	// 参数说明：
	// - ctx：原调用预算。
	// - service：同一配置固定的逻辑服务。
	// 返回：返回后保持稳定的实例列表。空列表为当前无实例。
	Discover(ctx context.Context, service string) ([]DiscoveryCandidate, error)

	// SubmitIfCurrent 业务作用：在提供者同一撤权边界内复验已选实例并同步登记一次本地任务。
	// 参数说明：
	// - ctx：与查询、建连和业务使用相同的调用预算。
	// - service：本次观察所属的同一逻辑服务。
	// - candidate：原观察的完整候选，包括元数据、流量许可与权重。
	// - submit：资格成立时同步调用一次的短本地动作。
	// 返回：若不再当前则拒绝。动作登记成功后仍不得以返回错误证明没有实际提交。
	SubmitIfCurrent(ctx context.Context, service string, candidate DiscoveryCandidate, submit func() error) error
}

// DiscoveryClientOptions 固定本逻辑服务的在途容量、总请求期限和池策略。
type DiscoveryClientOptions struct {
	MaxInflight    int
	RequestTimeout time.Duration
	Pool           DiscoveryPoolOptions
}

// DiscoveryClient 管理固定逻辑服务的发现和已受理调用，复制句柄仍共享同一真实责任。
type DiscoveryClient struct {
	state *discoveryClientState
}

type discoveryClientState struct {
	provider DiscoveryProvider
	observed *discoveryObservationSource
	service  string
	timeout  time.Duration
	pool     *DiscoveryPool
	slots    chan struct{}
	stop     chan struct{}
	done     chan struct{}
	cursor   atomic.Uint64
	mu       sync.Mutex
	calls    sync.WaitGroup
	closed   bool
}

type managedDiscoveryCall struct {
	owner     *discoveryClientState
	ctx       context.Context
	cancel    context.CancelFunc
	candidate DiscoveryCandidate
	entry     *discoveryPoolEntry
	conn      *grpc.ClientConn
	observed  *discoveryObservationSelection
}

// NewDiscoveryClient 业务作用：冻结逻辑服务、发现权威和通过它受理的总调用边界。
// 参数说明：
// - provider：支持同步复验的原发现提供者。
// - service：保留大小写的稳定逻辑服务名称。
// - options：原调用和池配置。零值采用 128 个在途调用和 5 秒总期限。
// 返回：未进行网络查询的受管客户端。缺失提供者、无效逻辑名或超限配置拒绝。
func NewDiscoveryClient(provider DiscoveryProvider, service string, options DiscoveryClientOptions) (*DiscoveryClient, error) {
	if provider == nil {
		return nil, ErrDiscoveryClientOptions
	}
	return newDiscoveryClient(provider, nil, service, options)
}

// newDiscoveryClient 业务作用：在明确选择的单一来源内装配共享调用容量、真实连接池和关闭责任。
// 参数说明：
// - provider：原注入发现权威，使用共享观察时为空。
// - observed：固定共享观察源，使用原提供者时为空。
// - service：此客户端的固定逻辑服务。
// - options：调用总期限、容量和安全拨号配置。
// 返回：没有开始网络查询的客户端。非法配置或池准备失败时拒绝。
func newDiscoveryClient(provider DiscoveryProvider, observed *discoveryObservationSource, service string, options DiscoveryClientOptions) (*DiscoveryClient, error) {
	if options.MaxInflight == 0 {
		options.MaxInflight = 128
	}
	if options.RequestTimeout == 0 {
		options.RequestTimeout = 5 * time.Second
	}
	if (provider == nil) == (observed == nil) || len(service) == 0 || len(service) > 512 || strings.TrimSpace(service) != service ||
		strings.ContainsFunc(service, unicode.IsControl) || options.MaxInflight < 1 || options.MaxInflight > 65_536 ||
		options.RequestTimeout <= 0 || options.RequestTimeout > time.Hour {
		return nil, ErrDiscoveryClientOptions
	}
	pool, err := NewDiscoveryPool(options.Pool)
	if err != nil {
		return nil, err
	}
	state := &discoveryClientState{
		provider: provider,
		observed: observed,
		service:  strings.Clone(service),
		timeout:  options.RequestTimeout,
		pool:     pool,
		slots:    make(chan struct{}, options.MaxInflight),
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
	}
	state.cursor.Store(rand.Uint64())
	return &DiscoveryClient{state: state}, nil
}

// Use 业务作用：从当前服务事实取得一个已认证通道并登记原调用，使候选选择与真正的业务使用之间有提交门禁。
// 参数说明：
// - ctx：本次调用的取消与可选更早期限。
// - call：接收同一总预算与固定连接的业务回调，返回前须结束创建的全部 RPC 和流。
// 返回：原结果或发现、容量、提交及预算错误。已登记的回调真实退出后才归还所有责任。
func (c *DiscoveryClient) Use(ctx context.Context, call func(context.Context, grpc.ClientConnInterface) error) error {
	if call == nil {
		return ErrDiscoveryClientOptions
	}
	request, err := c.beginCall(ctx)
	if err != nil {
		return err
	}
	defer request.release()
	return request.owner.submitCall(request.ctx, request.candidate, request.observed, func() error {
		return call(request.ctx, request.conn)
	})
}

// beginCall 业务作用：为原调用统一取得总期限、在途名额、当前发现候选及实际连接借用。
// 参数说明：
// - ctx：本次使用的原调用者取消和期限。
// 返回：固定调用责任；任一步失败都会先归还此前取得的真实责任。
func (c *DiscoveryClient) beginCall(ctx context.Context) (*managedDiscoveryCall, error) {
	if c == nil || c.state == nil || ctx == nil {
		return nil, ErrDiscoveryClientOptions
	}
	s := c.state
	budget, cancel := context.WithTimeout(ctx, s.timeout)
	if err := s.acquireCall(budget); err != nil {
		cancel()
		return nil, err
	}
	request := &managedDiscoveryCall{
		owner:  s,
		ctx:    budget,
		cancel: cancel,
	}
	delivered := false
	defer func() {
		if !delivered {
			request.release()
		}
	}()
	candidate, observed, err := s.selectCandidate(budget)
	if err != nil {
		return nil, err
	}
	request.observed = observed
	id, err := identifyDiscoveryInstance(candidate.Instance)
	if err != nil {
		return nil, err
	}
	request.candidate = candidate
	request.entry, request.conn, err = s.pool.state.acquire(budget, id, candidate.Instance, observed)
	if err != nil {
		return nil, err
	}
	delivered = true
	return request, nil
}

// release 业务作用：在原调用完成时归还观察需求、真实通道和在途名额。
// 参数说明: 无。
// 返回：归还后原关闭观察者可以据此确认本次调用责任已结束。
func (r *managedDiscoveryCall) release() {
	r.cancel()
	if r.entry != nil {
		r.owner.pool.state.release(r.entry)
	}
	if r.observed != nil {
		// 流与真实读写继续使用原资格和连接时，不能让该调用的观察需求提前退役。
		r.observed.watch.Close()
	}
	<-r.owner.slots
	r.owner.calls.Done()
}

// acquireCall 业务作用：等待有限在途名额并在关闭边界内登记原查询和随后执行责任。
// 参数说明：
// - ctx：包含排队时间的原预算。
// 返回：登记成功时调用方应实际归还名额和等待责任。停止或取消时不登记。
func (s *discoveryClientState) acquireCall(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.stop:
		return ErrDiscoveryClientClosed
	case s.slots <- struct{}{}:
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// 即使名额与关闭同时可用，关闭后的工作也不能进入真实责任集合。
	if s.closed || ctx.Err() != nil {
		<-s.slots
		if s.closed {
			return ErrDiscoveryClientClosed
		}
		return ctx.Err()
	}
	s.calls.Add(1)
	return nil
}

// selectCandidate 业务作用：在唯一来源的当前快照内选择健康、启用且权重可用的完整实例。
// 参数说明：
// - ctx：同一次调用的总预算。
// 返回：只选择一项候选，使用共享来源时同时转移同一观察需求。空集、重复、来源失败、容量超限或取消均保留失败。
func (s *discoveryClientState) selectCandidate(ctx context.Context) (result DiscoveryCandidate, selected *discoveryObservationSelection, err error) {
	var candidates []DiscoveryCandidate
	var observed *discoveryObservationSet
	if s.observed != nil {
		observed, err = s.observed.resolve(ctx, s.service)
		if err == nil {
			candidates = observed.candidates
			defer func() {
				if selected == nil {
					observed.watch.Close()
				}
			}()
		}
	} else {
		candidates, err = s.provider.Discover(ctx, s.service)
	}
	if cause := ctx.Err(); cause != nil {
		return DiscoveryCandidate{}, nil, cause
	}
	if err != nil || len(candidates) > maxDiscoveryCandidates {
		return DiscoveryCandidate{}, nil, ErrDiscoveryLookup
	}
	eligible := make([]DiscoveryCandidate, 0, len(candidates))
	seen := make(map[discoveryInstanceID]struct{}, len(candidates))
	var allowed map[discoveryInstanceID]nadisc.Candidate
	if observed != nil {
		allowed = make(map[discoveryInstanceID]nadisc.Candidate, len(candidates))
	}
	for _, candidate := range candidates {
		if !candidate.Healthy || !candidate.Enabled || !(candidate.Weight > 0) || math.IsInf(candidate.Weight, 0) {
			continue
		}
		id, err := identifyDiscoveryInstance(candidate.Instance)
		if err != nil {
			return DiscoveryCandidate{}, nil, ErrDiscoveryLookup
		}
		if _, duplicate := seen[id]; duplicate {
			return DiscoveryCandidate{}, nil, ErrDiscoveryLookup
		}
		seen[id] = struct{}{}
		if observed != nil {
			original, exists := observed.member(candidate.Instance)
			if !exists {
				return DiscoveryCandidate{}, nil, ErrDiscoveryLookup
			}
			allowed[id] = original
		}
		eligible = append(eligible, candidate)
	}
	if observed != nil {
		observed.retireMissing(ctx, s.pool.state, allowed)
	}
	// 当前权威空集不能使用曾经连通过的其他候选或把逻辑名交给 DNS。
	if len(eligible) == 0 {
		return DiscoveryCandidate{}, nil, ErrNoDiscoveryCandidates
	}
	choice := eligible[(s.cursor.Add(1)-1)%uint64(len(eligible))]
	choice.Instance.Metadata = maps.Clone(choice.Instance.Metadata)
	if observed != nil {
		selected, err = observed.selectCandidate(choice.Instance)
		if err != nil {
			return DiscoveryCandidate{}, nil, err
		}
	}
	return choice, selected, nil
}

// Close 业务作用：不可逆地结束新调用和新的连接借用，等待已有查询、提交栈和连接真实退出。
// 参数说明：
// - ctx：本次关闭观察期限，取消后可继续观察。
// 返回：所有原责任已结束时成功。等待超时后仍由原客户端持有真实收尾。
func (c *DiscoveryClient) Close(ctx context.Context) error {
	if c == nil || c.state == nil || ctx == nil {
		return ErrDiscoveryClientOptions
	}
	s := c.state
	s.mu.Lock()
	if !s.closed {
		// 先撤销提交权再交给唯一收尾任务，新查询或迟到提供者不能补登记。
		s.closed = true
		close(s.stop)
		go func() {
			_ = s.pool.Close(context.Background())
			s.calls.Wait()
			close(s.done)
		}()
	}
	s.mu.Unlock()
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		select {
		case <-s.done:
			return nil
		default:
			return ctx.Err()
		}
	}
}
