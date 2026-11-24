package nagrpc

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"

	"nasa/nadisc"
)

var (
	ErrDiscoveryPoolOptions  = errors.New("nagrpc: invalid discovery pool options")
	ErrDiscoveryPoolClosed   = errors.New("nagrpc: discovery pool closed")
	ErrDiscoveryPoolCapacity = errors.New("nagrpc: discovery pool capacity exhausted")
	ErrDiscoveryRetired      = errors.New("nagrpc: discovery connection retired")
)

// DiscoveryPoolOptions 固定池的拨号策略、总责任容量和单次实际握手预算。
type DiscoveryPoolOptions struct {
	Dial                  DiscoveryDialOptions
	MaxConnections        int
	DialTimeout           time.Duration
	IdleTimeout           time.Duration
	MaxConnectionAge      time.Duration
	InitialConnectBackoff time.Duration
	MaxConnectBackoff     time.Duration
}

// DiscoveryPool 管理已有发现证据对应的实际连接，独立记录握手和借用责任。
type DiscoveryPool struct {
	state *discoveryPoolState
}

type discoveryPoolState struct {
	mu          sync.Mutex
	options     DiscoveryPoolOptions
	entries     map[discoveryInstanceID]*discoveryPoolEntry
	failures    map[discoveryInstanceID]discoveryDialFailure
	remaining   int
	closed      bool
	monitorDone bool
	wake        chan struct{}
	done        chan struct{}
}

type discoveryPoolEntry struct {
	id       discoveryInstanceID
	ready    chan struct{}
	cancel   context.CancelFunc
	conn     *grpc.ClientConn
	users    int
	retired  bool
	err      error
	born     time.Time
	idle     time.Time
	retry    time.Duration
	observed nadisc.Candidate
}

// NewDiscoveryPool 业务作用：冻结共享连接的信任策略，并限制同时存在的握手、连接和退役责任。
// 参数说明：
// - options：拨号策略、池容量和时间边界。零值采用 16 连接、5 秒握手、30 秒空闲、5 分钟总寿命和 100 毫秒至 5 秒退避。
// 返回：独立连接池，容量超过 1024 或期限超过一小时等无效计划拒绝，不拨号。
func NewDiscoveryPool(options DiscoveryPoolOptions) (*DiscoveryPool, error) {
	if options.MaxConnections == 0 {
		options.MaxConnections = 16
	}
	if options.DialTimeout == 0 {
		options.DialTimeout = 5 * time.Second
	}
	if options.IdleTimeout == 0 {
		options.IdleTimeout = 30 * time.Second
	}
	if options.MaxConnectionAge == 0 {
		options.MaxConnectionAge = 5 * time.Minute
	}
	if options.InitialConnectBackoff == 0 {
		options.InitialConnectBackoff = 100 * time.Millisecond
	}
	if options.MaxConnectBackoff == 0 {
		options.MaxConnectBackoff = 5 * time.Second
	}
	if options.MaxConnections < 1 || options.MaxConnections > 1024 || options.DialTimeout <= 0 || options.DialTimeout > time.Hour ||
		options.IdleTimeout <= 0 || options.IdleTimeout > time.Hour || options.MaxConnectionAge <= 0 || options.MaxConnectionAge > time.Hour ||
		options.InitialConnectBackoff <= 0 || options.InitialConnectBackoff > options.MaxConnectBackoff || options.MaxConnectBackoff > time.Hour {
		return nil, ErrDiscoveryPoolOptions
	}
	if options.Dial.TLS != nil {
		if options.Dial.TLS.InsecureSkipVerify || len(options.Dial.AllowedAuthorities) == 0 {
			return nil, ErrDiscoveryTLS
		}
		options.Dial.TLS = cloneDiscoveryTLSConfig(options.Dial.TLS)
	}
	if options.Dial.Protocol != nil {
		protocol := *options.Dial.Protocol
		options.Dial.Protocol = &protocol
	}
	options.Dial.AllowedAuthorities = slices.Clone(options.Dial.AllowedAuthorities)
	state := &discoveryPoolState{
		options:  options,
		entries:  make(map[discoveryInstanceID]*discoveryPoolEntry),
		failures: make(map[discoveryInstanceID]discoveryDialFailure),
		wake:     make(chan struct{}, 1),
		done:     make(chan struct{}),
	}
	go state.monitorConnections()
	return &DiscoveryPool{state: state}, nil
}

// Use 业务作用：按完整实例事实借用实际通道，同实例并发等待唯一握手。
// 参数说明：
// - ctx：等待共享握手的取消和期限，业务调用可继续使用同一上下文。
// - instance：已选实例，调用期间保持元数据稳定。
// - call：在原通道内同步执行的业务，返回前须结束所有创建的 RPC 和流。
// 返回：拨号、容量、取消或业务原错误。回调实际退出后才归还原连接借用。
func (p *DiscoveryPool) Use(ctx context.Context, instance DiscoveryInstance, call func(grpc.ClientConnInterface) error) error {
	if p == nil || p.state == nil || ctx == nil || call == nil {
		return ErrDiscoveryPoolOptions
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s := p.state
	id, err := identifyDiscoveryInstance(instance)
	if err != nil {
		return err
	}
	entry, conn, err := s.acquire(ctx, id, instance, nil)
	if err != nil {
		return err
	}
	defer s.release(entry)
	if err := ctx.Err(); err != nil {
		return err
	}
	return call(conn)
}

// acquire 业务作用：在共享池内独占建立某实例的原通道，等待者无法提前归还或重新发布同一责任。
// 参数说明：
// - ctx：本次借用等待的取消和期限。
// - id：完整实例事实的稳定身份。
// - instance：用于首次拨号的实际发现实例。
// - publication：共享观察模式下，握手后仍须复验的原候选。
// 返回：已登记实际借用的条目与连接。原握手失败、关闭、摘除或等待取消时拒绝。
func (s *discoveryPoolState) acquire(ctx context.Context, id discoveryInstanceID, instance DiscoveryInstance, publication *discoveryObservationSelection) (*discoveryPoolEntry, *grpc.ClientConn, error) {
	entry, err := s.openEntry(ctx, id, instance, publication)
	if err != nil {
		return nil, nil, err
	}
	select {
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	case <-entry.ready:
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	s.mu.Lock()
	// 握手成功只是连接事实，真正借用时仍须复验原池和当前条目的开放资格。
	if s.closed {
		s.mu.Unlock()
		return nil, nil, ErrDiscoveryPoolClosed
	}
	if failure := entry.err; failure != nil {
		s.mu.Unlock()
		return nil, nil, failure
	}
	if entry.retired {
		s.mu.Unlock()
		return nil, nil, ErrDiscoveryRetired
	}
	if !time.Now().Before(s.connectionDeadlineLocked(entry)) {
		// 监督调度可能迟到，借用在同一锁下复验绝对期限并收回已失效条目。
		closing := s.retireLocked(entry)
		s.mu.Unlock()
		s.closeConnection(closing)
		return nil, nil, ErrDiscoveryRetired
	}
	if entry.users == 0 {
		s.signalMonitor()
	}
	entry.users++
	conn := entry.conn
	s.mu.Unlock()
	return entry, conn, nil
}

// openEntry 业务作用：取得当前有效条目或登记唯一共享拨号，过期连接不能阻挡有效替换。
// 参数说明：
// - ctx：本次申请的取消和期限。
// - id：完整实例的稳定身份。
// - instance：用于首次拨号的实例事实。
// - publication：需要通过原发现源复验的候选，独立池传空值。
// 返回：可等待的实际条目。容量仍被旧借用占用时拒绝新增连接。
func (s *discoveryPoolState) openEntry(ctx context.Context, id discoveryInstanceID, instance DiscoveryInstance, publication *discoveryObservationSelection) (*discoveryPoolEntry, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return nil, ErrDiscoveryPoolClosed
		}
		if entry := s.entries[id]; entry != nil {
			if entry.conn == nil || time.Now().Before(s.connectionDeadlineLocked(entry)) {
				s.mu.Unlock()
				return entry, nil
			}
			// 年龄或空闲到期后先撤销旧条目，再尝试用仍可用的总容量建立替换。
			closing := s.retireLocked(entry)
			s.mu.Unlock()
			s.closeConnection(closing)
			continue
		}
		if s.remaining == s.options.MaxConnections {
			s.mu.Unlock()
			return nil, ErrDiscoveryPoolCapacity
		}
		plan, err := NewDiscoveryDialPlan(instance, s.options.Dial)
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		retry, err := s.reserveBackoffLocked(id)
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		dialCtx, cancel := context.WithTimeout(context.Background(), s.options.DialTimeout)
		entry := &discoveryPoolEntry{
			id:     id,
			ready:  make(chan struct{}),
			cancel: cancel,
			retry:  retry,
		}
		if publication != nil {
			entry.observed = publication.candidate
			failure := s.failures[id]
			failure.observed = publication.candidate
			s.failures[id] = failure
		}
		// 先计入原拨号责任再交付等待通道，某个等待者退出不能启动重复握手。
		s.remaining++
		s.entries[id] = entry
		s.mu.Unlock()
		var retained *discoveryObservationSelection
		if publication != nil {
			// 观察锁先于发布时的池锁。这里只在释放池锁后把需求实际移交给独立拨号。
			retained, err = publication.retainForDial(dialCtx)
			if err != nil {
				failure := ErrDiscoveryAdmission
				if cause := dialCtx.Err(); cause != nil {
					failure = cause
				}
				cancel()
				s.finishDial(entry, nil, failure, false)
				return entry, nil
			}
		}
		go s.dial(dialCtx, cancel, entry, plan, retained)
		return entry, nil
	}
}

// dial 业务作用：承担唯一连接尝试，在握手真实就绪且原条目仍受理时提交连接。
// 参数说明：
// - ctx：原共享拨号期限。
// - cancel：释放该拨号的计时责任。
// - entry：拨号开始前已计入容量的原条目。
// - plan：已经冻结的单实例拨号参数。
// - publication：原发现候选的独立观察需求。
// 返回：发布实际连接或共享失败，迟到连接仍由本池关闭后才归还容量。
func (s *discoveryPoolState) dial(ctx context.Context, cancel context.CancelFunc, entry *discoveryPoolEntry, plan *DiscoveryDialPlan, publication *discoveryObservationSelection) {
	defer cancel()
	conn, err := plan.Dial(ctx)
	if err != nil || publication == nil {
		if publication != nil {
			publication.watch.Close()
		}
		s.closeConnection(s.finishDial(entry, conn, err, err != nil))
		return
	}
	var closing *grpc.ClientConn
	admission := publication.watch.SubmitIfCurrent(ctx, publication.candidate, publication.strict, func() error {
		// 握手只证明物理通道可用。先复验原发现事实，再向原池发布连接并通知等待者。
		closing = s.finishDial(entry, conn, nil, false)
		return nil
	})
	publication.watch.Close()
	if admission != nil {
		// 权威撤销属于候选失效，原通道必须关闭，不能增加该地址的网络故障退避。
		failure := ErrDiscoveryAdmission
		if cause := ctx.Err(); cause != nil {
			failure = cause
		}
		closing = s.finishDial(entry, conn, failure, false)
	}
	s.closeConnection(closing)
}

// finishDial 业务作用：裁决原条目的发布或退役，并交付仍需物理关闭的连接。
// 参数说明：
// - entry：原拨号持有的唯一池条目。
// - conn：握手成功后仍由原任务持有的通道，网络失败时为空。
// - result：经拨号和共享发现裁决的结局。
// - networkFailure：是否为实际握手失败，用于决定冷却资格。
// 返回：需要在保护锁外关闭的通道。持锁期间只发布状态和通知。
func (s *discoveryPoolState) finishDial(entry *discoveryPoolEntry, conn *grpc.ClientConn, result error, networkFailure bool) *grpc.ClientConn {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry.cancel = nil
	entry.conn = conn
	entry.err = result
	if entry.retired {
		entry.err = ErrDiscoveryRetired
	} else if result != nil {
		// 原失败条目失去复用资格，真实网络失败从退出时刻起算冷却。
		entry.retired = true
		delete(s.entries, entry.id)
		if networkFailure {
			failure := s.failures[entry.id]
			failure.until = time.Now().Add(entry.retry)
			s.failures[entry.id] = failure
		} else {
			delete(s.failures, entry.id)
		}
	} else {
		delete(s.failures, entry.id)
		entry.born = time.Now()
		entry.idle = entry.born
		s.signalMonitor()
	}
	close(entry.ready)
	if conn == nil {
		s.finishLocked()
		return nil
	}
	return entry.takeClosingLocked()
}

// release 业务作用：归还实际回调借用，在末次回调退出后关闭已摘除连接。
// 参数说明：
// - entry：本次同步回调独占的一份借用所对应的原条目。
// 返回：借用只归还一次，连接真实关闭后才归还池总容量。
func (s *discoveryPoolState) release(entry *discoveryPoolEntry) {
	s.mu.Lock()
	entry.users--
	if entry.users == 0 && !entry.retired {
		// 只有末次实际借用归还后才重新起算空闲，业务流持续期间仍保留原通道。
		entry.idle = time.Now()
		s.signalMonitor()
	}
	closing := entry.takeClosingLocked()
	s.mu.Unlock()
	s.closeConnection(closing)
}
