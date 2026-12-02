package nadisc

import (
	"context"
	"errors"
	"sync"
	"time"
)

var ErrCapacity = errors.New("nadisc: service observation capacity exhausted")

// ProviderSnapshot 提供一次完整的后端观察和实际证据等级。
type ProviderSnapshot struct {
	Instances    []Instance
	Evidence     EvidenceKind
	ChangeCursor string // 可选的原响应等待游标，不参与成员身份和路由授权。
}

// ChangeWaiter 是发现源可选的变更提醒能力，由连接从最后一次完整成功的同服务游标开始等待。
// 实现可提供 ChangeWaitStreams() int 声明每轮并行的实际流数量，缺省按一条流计费。
type ChangeWaiter interface {
	// ChangeWaitTimeout 业务作用：声明实际长等待的一次预算，区别于普通完整查询。
	// 参数说明: 无。
	// 返回：正的固定期限。零值表示当前来源仅轮询。
	ChangeWaitTimeout() time.Duration

	// AwaitChanges 业务作用：等待同一来源和同一服务可能发生的变化，促使 owner 重新完整读取。
	// 参数说明：
	// - ctx：该次等待的总预算，失去需求或下一轮完整查询时可能取消。
	// - service：提交完整快照时的原服务名。
	// - cursor：该次快照返回的不透明游标。
	// 返回：有变更提示或服务端等待结束时成功。权限、证据或其它失败按发现错误表达。返回前等待实际工作退出。
	AwaitChanges(ctx context.Context, service, cursor string) error
}

// Provider 是具名连接使用的固定发现源。
type Provider interface {
	// Observe 业务作用：读取所选来源内一个服务的完整事实。
	// 参数说明：
	// - ctx：包含排队和远端读取的绝对单轮预算。
	// - service：保留原大小写的逻辑服务。
	// 返回：完整集合或错误。空集表示权威无实例；权限失效返回 ErrAuthority，不完整返回 ErrEvidence。实现须等待实际工作退出，不再修改交付数据。
	Observe(ctx context.Context, service string) (ProviderSnapshot, error)
}

// ConnectionOptions 固定具名连接的观察策略及共享容量。
type ConnectionOptions struct {
	Snapshot             Policy
	PollInterval         time.Duration // 零值为五秒。
	RequestTimeout       time.Duration // 零值为三秒。
	IdleTimeout          time.Duration // 零值为三十秒。
	InitialBackoff       time.Duration // 零值为一秒。
	MaxBackoff           time.Duration // 零值为三十秒。
	MaxServices          int           // 零值为 128。
	MaxConcurrentQueries int           // 零值最多同时查询八个服务。
	MaxConcurrentWatches int           // 零值最多同时等待八个服务的通知。
}

// Connection 持有一个 qualifier 内的共享查询、实际 provider 调用和关闭责任。
type Connection struct {
	mu          sync.Mutex
	provider    Provider
	change      ChangeWaiter
	changeLimit time.Duration
	changeWidth int
	name        string
	options     ConnectionOptions
	ctx         context.Context
	cancel      context.CancelFunc
	queries     chan struct{}
	watches     chan struct{}
	done        chan struct{}
	services    map[string]*serviceWatch
	workers     int
	closed      bool
	shared      *ownerQuota
}

type serviceWatch struct {
	name           string
	observation    *Observation
	updated        chan struct{}
	wake           chan struct{}
	done           chan struct{}
	borrowers      int
	idleSince      time.Time
	idleCleared    bool
	demandRevision uint64
	cancelWatch    context.CancelFunc
	pending        *changeWait // 仅由该服务的实际查询任务访问。
}

// Watch 保留一个服务的观察需求，可以等待、读取并以原观察提交。
type Watch struct {
	mu         sync.RWMutex
	connection *Connection
	service    *serviceWatch
	closed     bool
}

// NewConnection 业务作用：为明确选定的发现环境冻结查询后端、并发上限和查询时效。
// 参数说明：
// - name：具名来源，独立于逻辑服务名。
// - provider：始终绑定此来源的并发安全查询实现。
// - options：轮询、超时、空闲、退避及证据预算。
// 返回：尚无服务需求的连接。无效配置拒绝，构造不访问网络或创建轮询任务。
func NewConnection(name string, provider Provider, options ConnectionOptions) (*Connection, error) {
	if provider == nil || !validIdentity(name, 128) {
		return nil, ErrConfig
	}
	policy, err := normalizePolicy(options.Snapshot)
	if err != nil {
		return nil, err
	}
	options.Snapshot = policy
	if options.PollInterval == 0 {
		options.PollInterval = 5 * time.Second
	}
	if options.RequestTimeout == 0 {
		options.RequestTimeout = 3 * time.Second
	}
	if options.IdleTimeout == 0 {
		options.IdleTimeout = 30 * time.Second
	}
	if options.InitialBackoff == 0 {
		options.InitialBackoff = time.Second
	}
	if options.MaxBackoff == 0 {
		options.MaxBackoff = 30 * time.Second
	}
	if options.MaxServices == 0 {
		options.MaxServices = 128
	}
	if options.MaxConcurrentQueries == 0 {
		options.MaxConcurrentQueries = min(options.MaxServices, 8)
	}
	change, _ := provider.(ChangeWaiter)
	var changeLimit time.Duration
	changeWidth := 1
	if change != nil {
		changeLimit = change.ChangeWaitTimeout()
		if changeLimit < 0 || changeLimit > 2*time.Hour {
			return nil, ErrConfig
		}
		if multi, ok := change.(interface{ ChangeWaitStreams() int }); ok {
			changeWidth = multi.ChangeWaitStreams()
			if changeWidth < 1 || changeWidth > 16 {
				return nil, ErrConfig
			}
		}
	}
	if options.MaxConcurrentWatches == 0 {
		options.MaxConcurrentWatches = min(options.MaxServices*changeWidth, 8)
	}
	if options.MaxServices < 1 || options.MaxServices > 4096 || options.MaxConcurrentQueries < 1 || options.MaxConcurrentQueries > options.MaxServices ||
		options.MaxConcurrentWatches < 1 || options.MaxConcurrentWatches > options.MaxServices*changeWidth ||
		options.PollInterval < 10*time.Millisecond || options.PollInterval > time.Hour || options.RequestTimeout < 10*time.Millisecond ||
		options.RequestTimeout > time.Hour || options.IdleTimeout < 10*time.Millisecond || options.IdleTimeout > time.Hour ||
		options.InitialBackoff < 10*time.Millisecond || options.MaxBackoff < options.InitialBackoff || options.MaxBackoff > time.Hour {
		return nil, ErrConfig
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Connection{
		provider:    provider,
		change:      change,
		changeLimit: changeLimit,
		changeWidth: changeWidth,
		name:        name,
		options:     options,
		ctx:         ctx,
		cancel:      cancel,
		queries:     make(chan struct{}, options.MaxConcurrentQueries),
		watches:     make(chan struct{}, options.MaxConcurrentWatches),
		done:        make(chan struct{}),
		services:    make(map[string]*serviceWatch),
	}, nil
}

// Observe 业务作用：借用同服务唯一轮询，在调用方总期限内等待首次真实证据。
// 参数说明：
// - ctx：本次借用与等待预算，取消只归还本次需求。
// - service：此具名来源内的逻辑服务名。
// 返回：同一实际轮询的独立需求句柄。查询失败、无容量、取消或关闭时释放本次需求并返回相应错误。
func (c *Connection) Observe(ctx context.Context, service string) (*Watch, error) {
	if c == nil || c.ctx == nil || ctx == nil || !validIdentity(service, 512) {
		return nil, ErrConfig
	}
	watch, updated, err := c.borrow(ctx, service)
	if err != nil {
		return nil, err
	}
	_, err = watch.snapshot(ctx, false, false)
	if err != nil && err != ErrClosed && ctx.Err() == nil {
		select {
		case <-updated:
			_, err = watch.snapshot(ctx, false, false)
		case <-ctx.Done():
			err = ctx.Err()
		case <-c.ctx.Done():
			err = ErrClosed
		}
	}
	if err != nil {
		watch.Close()
		return nil, err
	}
	return watch, nil
}

// borrow 业务作用：复用同服务的真实观察 owner，仅在首次需求时登记工作和容量。
// 参数说明：
// - ctx：取得目录锁后也必须有效的消费者预算。
// - service：调用方选定并通过格式校验的服务。
// 返回：新的需求句柄和下一次证据通知。已有槽复用，关闭、超时或目录满不启动查询。
func (c *Connection) borrow(ctx context.Context, service string) (*Watch, <-chan struct{}, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if c.admissionClosed() {
		return nil, nil, ErrClosed
	}
	slot := c.services[service]
	if slot == nil {
		if c.workers >= c.options.MaxServices {
			return nil, nil, ErrCapacity
		}
		slot = &serviceWatch{
			name: service,
			observation: &Observation{
				scope: Scope{
					Qualifier: c.name,
					Service:   service,
				},
				policy:     c.options.Snapshot,
				generation: 1,
				shared:     c.shared,
			},
			updated: make(chan struct{}),
			wake:    make(chan struct{}, 1),
			done:    make(chan struct{}),
		}
		// 先登记独占服务槽和实际工作数，再发出查询，消费者才能共享原责任。
		c.services[service] = slot
		c.workers++
		go c.run(slot)
	}
	if slot.borrowers == 0 && !slot.idleSince.IsZero() && time.Since(slot.idleSince) >= c.options.IdleTimeout {
		c.clearIdleEvidence(slot)
	}
	slot.borrowers++
	if slot.borrowers == 1 {
		slot.notify()
	}
	return &Watch{
		connection: c,
		service:    slot,
	}, slot.updated, nil
}

// Close 业务作用：先撤销本来源全部资格，再等待仍在进行的真实 provider 调用退出。
// 参数说明：
// - ctx：调用者本次等待的上限，重复调用可以继续等待原责任。
// 返回：全部观察者实际停止后成功。等待超时保留原关闭责任，不能重新启动已关闭来源。
func (c *Connection) Close(ctx context.Context) error {
	if c == nil || c.ctx == nil || ctx == nil {
		return ErrConfig
	}
	c.stopAdmission()
	select {
	case <-c.done:
		return nil
	case <-ctx.Done():
		select {
		case <-c.done:
			return nil
		default:
			return ctx.Err()
		}
	}
}

// stopAdmission 业务作用：在等待真实后端退出以前撤销当前连接的全部发送资格。
// 参数说明: 无。
// 返回：重复停止复用原完成信号，不等待实际网络工作。
func (c *Connection) stopAdmission() {
	c.mu.Lock()
	if !c.closed {
		// 先撤销所有观察证据，再取消在途 provider，不让停止期间的旧资格提交新工作。
		c.closed = true
		for _, slot := range c.services {
			slot.observation.Close()
		}
		c.cancel()
		if c.workers == 0 {
			close(c.done)
		}
	}
	c.mu.Unlock()
}

// Snapshot 业务作用：读取同一服务轮询已经公开的当前证据。
// 参数说明：
// - ctx：业务总期限。
// - strict：是否要求最近一次观察成功。
// 返回：有效完整快照。句柄关闭或原观察撤权时返回相应错误。
func (w *Watch) Snapshot(ctx context.Context, strict bool) (Snapshot, error) {
	return w.snapshot(ctx, strict, true)
}

// snapshot 业务作用：区分内部首次成功检查和对外快照，后者继续计入共享额度。
// 参数说明：
// - ctx：观察期限。
// - strict：要求最近查询成功。
// - retain：是否交付长期保留的外部快照。
// 返回：当前证据或失败，撤权后不产生新快照。
func (w *Watch) snapshot(ctx context.Context, strict, retain bool) (Snapshot, error) {
	if w == nil {
		return Snapshot{}, ErrConfig
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed || w.service == nil {
		return Snapshot{}, ErrClosed
	}
	w.connection.mu.Lock()
	defer w.connection.mu.Unlock()
	if w.connection.admissionClosed() {
		return Snapshot{}, ErrClosed
	}
	return w.service.observation.snapshot(ctx, strict, retain)
}

// SubmitIfCurrent 业务作用：在原服务观察的保护域内复验并提交一次本地传输。
// 参数说明：
// - ctx：业务总期限。
// - candidate：来自同一观察的原候选。
// - strict：是否禁用暂时故障后的宽限。
// - submit：快速同步登记，不能阻塞、执行网络或重入发现入口。
// 返回：原资格仍有效时才调用一次 submit；已关闭句柄不授权新工作。
func (w *Watch) SubmitIfCurrent(ctx context.Context, candidate Candidate, strict bool, submit func() error) error {
	if w == nil {
		return ErrConfig
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed || w.service == nil {
		return ErrClosed
	}
	w.connection.mu.Lock()
	defer w.connection.mu.Unlock()
	if w.connection.admissionClosed() {
		return ErrClosed
	}
	return w.service.observation.SubmitIfCurrent(ctx, candidate, strict, submit)
}

// SubmitSnapshotIfCurrent 业务作用：用仍有效的完整集合授权批量本地维护，旧集合不能影响新成员。
// 参数说明：
// - ctx：原维护操作的期限。
// - snapshot：从当前观察取得的完整证据。
// - submit：同步交付本地维护动作，不得等待 I/O 或重入观察。
// 返回：原集合仍是最新完整成功结果时执行回调。新的成功、失败、过期或观察关闭时拒绝。
func (w *Watch) SubmitSnapshotIfCurrent(ctx context.Context, snapshot Snapshot, submit func() error) error {
	if w == nil || ctx == nil || submit == nil {
		return ErrConfig
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed || w.service == nil {
		return ErrClosed
	}
	c := w.connection
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.admissionClosed() {
		return ErrClosed
	}
	o := w.service.observation
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := o.checkLocked(time.Now(), true); err != nil {
		return err
	}
	// 维护作用于整个集合，即使选定成员未变，更早的结果也不能收回后来出现的实例。
	if snapshot.owner != o || snapshot.data != o.current || snapshot.revision != o.sequence {
		return ErrSuperseded
	}
	return submit()
}

// Retain 业务作用：为独立的实际工作保留原服务观察，原消费者取消不能提前归还新需求。
// 参数说明：
// - ctx：接手工作前仍须有效的原任务预算。
// 返回：同一服务槽的独立句柄。关闭、超时或没有有效句柄时拒绝，不查询其它来源或建立新观察。
func (w *Watch) Retain(ctx context.Context) (*Watch, error) {
	if w == nil || ctx == nil {
		return nil, ErrConfig
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed || w.service == nil {
		return nil, ErrClosed
	}
	c := w.connection
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.admissionClosed() {
		return nil, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// 原句柄仍打开时只能续持同一观察，避免独立任务持有已退役的目录。
	w.service.borrowers++
	return &Watch{
		connection: c,
		service:    w.service,
	}, nil
}

// Close 业务作用：归还此消费者的服务需求，不停止其他消费者共享的观察。
// 参数说明: 无。
// 返回：此句柄停止读取和提交；最后一个需求退出后启动空闲回收时钟。重复关闭无副作用。
func (w *Watch) Close() {
	if w == nil {
		return
	}
	w.mu.Lock()
	if w.closed || w.service == nil {
		w.mu.Unlock()
		return
	}
	w.closed = true
	w.mu.Unlock()
	c, slot := w.connection, w.service
	c.mu.Lock()
	slot.borrowers--
	if slot.borrowers == 0 {
		slot.idleSince = time.Now()
		slot.idleCleared = false
		slot.demandRevision++
		if slot.cancelWatch != nil {
			// 最后一位消费者离开时立即取消阻塞读取，实际任务仍由观察 owner 等待。
			slot.cancelWatch()
		}
		slot.notify()
	}
	c.mu.Unlock()
}

// notify 业务作用：把共享需求变动通知唯一观察任务，允许合并已在队列中的提醒。
// 参数说明: 无。
// 返回：无阻塞。任务醒来后在连接锁内重读当前需求。
func (s *serviceWatch) notify() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// admissionClosed 业务作用：整个 owner 撤销时同步关闭各连接的新访问和发送资格。
// 参数说明: 无。
// 返回：当前连接或其共享 owner 已开始停止时为 true，调用方须持有连接锁。
func (c *Connection) admissionClosed() bool {
	return c.closed || c.shared != nil && c.shared.stopping.Load()
}
