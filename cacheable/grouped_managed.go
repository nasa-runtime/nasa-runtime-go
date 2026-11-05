package cacheable

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrGroupedCacheClosed     = errors.New("grouped cache admission closed")
	ErrGroupedCacheFull       = errors.New("grouped cache execution capacity exhausted")
	ErrGroupedWaitersFull     = errors.New("grouped cache waiter capacity exhausted")
	ErrGroupedIdentity        = errors.New("grouped cache identity exceeds byte limit")
	ErrGroupedValue           = errors.New("grouped cache value exceeds byte limit")
	ErrGroupedExecutionPanic  = errors.New("grouped cache execution panicked")
	ErrGroupedExecutionExited = errors.New("grouped cache execution exited without returning")
)

// ManagedGroupedCacheConfig 冻结一个缓存 owner 的执行、等待与单值交付边界。
// MaxValueBytes 不限制 loader 自行分配的内存或 Redis 驱动接收响应时的峰值。
type ManagedGroupedCacheConfig struct {
	// BackstopTTLSecs 为回填字段的过期秒数；零表示业务显式选择永久字段。
	BackstopTTLSecs int64
	// MaxInFlight 同时约束共享读取、回源、回填与显式失效的实际执行。
	MaxInFlight int
	// MaxWaiters 限制本 owner 尚未返回的 GetOrLoad 调用数。
	MaxWaiters int
	// MaxValueBytes 限制缓存命中与回源结果的交付字节，不包括调用方保留的副本。
	MaxValueBytes int
	// LoadTimeout 从共享执行受理时计时，不随新等待者加入而延长。
	LoadTimeout time.Duration
}

// ManagedGroupedCacheSnapshot 描述当前 owner 的责任，写入计数独立于并发状态采集。
type ManagedGroupedCacheSnapshot struct {
	Closed         bool
	InFlight       int
	Waiters        int
	Capacity       int
	WaiterCapacity int
	Writes         GroupedCacheStats
}

// ManagedGroupedCache 为分组缓存提供有界共享执行与持续关闭责任。
// 句柄值复制共享同一状态；Redis 客户端由宿主拥有，Wait 成功后才可撤下本 owner 的依赖。
type ManagedGroupedCache struct {
	state *managedGroupedState
}

// managedCacheBackend 只提供共享执行需要的命令面，不转移宿主客户端所有权。
type managedCacheBackend interface {
	GetOrLoad(context.Context, string, string, func(context.Context) ([]byte, error)) ([]byte, error)
	InvalidateField(context.Context, string, string) error
	InvalidateGroup(context.Context, string) error
	Stats() GroupedCacheStats
}

type managedGroupedState struct {
	mu       sync.Mutex
	config   ManagedGroupedCacheConfig
	cache    managedCacheBackend
	ctx      context.Context
	cancel   context.CancelFunc
	closed   bool
	inflight int
	waiters  int
	flights  map[string]*groupedFlight
	done     chan struct{}
	doneOnce sync.Once
}

type groupedFlight struct {
	done   chan struct{}
	ctx    context.Context
	cancel context.CancelFunc
	data   []byte
	err    error
}

// DefaultManagedGroupedCacheConfig 业务作用：提供有限的缓存执行与结果交付默认值。
// 参数说明: 无。
// 返回：一小时字段 TTL、64 个执行、1024 个等待者、1 MiB 单值和 5 秒共享执行期限。
func DefaultManagedGroupedCacheConfig() ManagedGroupedCacheConfig {
	return ManagedGroupedCacheConfig{
		BackstopTTLSecs: 3600,
		MaxInFlight:     64,
		MaxWaiters:      1024,
		MaxValueBytes:   1 << 20,
		LoadTimeout:     5 * time.Second,
	}
}

// NewManagedGroupedCache 业务作用：在业务开放前校验缓存预算并确认必要的字段过期能力。
// 参数说明：
// - ctx：宿主启动预算，探测还受 LoadTimeout 限制。
// - client：宿主拥有的 Redis 客户端，不由缓存关闭。
// - config：固定配置，执行数 1..65536，等待者 1..1048576，单值 1..64 MiB，期限大于零且不超过 24 小时。
// 返回：探测成功的独立 owner；非法配置或能力缺失返回错误，不启动加载任务。
func NewManagedGroupedCache(ctx context.Context, client redis.Cmdable, config ManagedGroupedCacheConfig) (*ManagedGroupedCache, error) {
	if ctx == nil {
		return nil, ErrGroupedCacheContext
	}
	if config.MaxInFlight < 1 || config.MaxInFlight > 65536 || config.MaxWaiters < 1 || config.MaxWaiters > 1048576 ||
		config.MaxValueBytes < 1 || config.MaxValueBytes > 64<<20 || config.LoadTimeout <= 0 || config.LoadTimeout > 24*time.Hour {
		return nil, ErrGroupedCacheConfig
	}
	startup, cancel := context.WithTimeout(ctx, config.LoadTimeout)
	defer cancel()
	cache, err := PrepareGroupedCache(startup, client, config.BackstopTTLSecs)
	if err != nil {
		return nil, err
	}
	owner, stop := context.WithCancel(context.Background())
	return &ManagedGroupedCache{
		state: &managedGroupedState{
			config:  config,
			cache:   cache,
			ctx:     owner,
			cancel:  stop,
			flights: make(map[string]*groupedFlight),
			done:    make(chan struct{}),
		},
	}, nil
}

// GetOrLoad 业务作用：在有限等待和执行容量内共享同一字段的实际读取与回源。
// 参数说明：
// - ctx：当前调用者的等待预算，取消不撤销共享执行，也不传递其 context 值。
// - group：Redis Hash 完整键，与 field 合计最多 4096 字节。
// - field：组内字段原文，同一身份的所有 loader 必须具有同一业务语义。
// - loader：接受 owner 执行 context 的同步回源函数；不得捕获短命事务或派生无人接管的工作，返回切片在共享执行结束前不可被其它 goroutine 修改。
// 返回：当前调用者独占的数据副本；容量、取消、正文失败或超限返回错误，等待取消不释放执行额度。
func (g *ManagedGroupedCache) GetOrLoad(ctx context.Context, group, field string, loader func(context.Context) ([]byte, error)) ([]byte, error) {
	if err := g.validateCall(ctx, group, field); err != nil {
		return nil, err
	}
	if loader == nil {
		return nil, ErrGroupedCacheConfig
	}
	s := g.state
	identity := groupedIdentity(group, field)
	s.mu.Lock()
	// 关闭与准入在同一保护区裁决，旧句柄不能在排干完成后新增责任。
	if err := s.admissionError(ctx); err != nil {
		s.mu.Unlock()
		return nil, err
	}
	if s.waiters == s.config.MaxWaiters {
		s.mu.Unlock()
		return nil, ErrGroupedWaitersFull
	}
	flight := s.flights[identity]
	if flight == nil {
		if s.inflight == s.config.MaxInFlight {
			s.mu.Unlock()
			return nil, ErrGroupedCacheFull
		}
		execution, cancel := context.WithTimeout(s.ctx, s.config.LoadTimeout)
		flight = &groupedFlight{
			done:   make(chan struct{}),
			ctx:    execution,
			cancel: cancel,
		}
		s.flights[identity] = flight
		s.inflight++
		go s.execute(identity, group, field, flight, loader)
	}
	s.waiters++
	s.mu.Unlock()
	defer s.detachWaiter()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-flight.done:
	case <-flight.ctx.Done():
		select {
		case <-flight.done:
		default:
			return nil, flight.ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if flight.err != nil {
		return nil, flight.err
	}
	return bytes.Clone(flight.data), nil
}

// execute 业务作用：保留共享执行到 Redis、loader 和回填收尾全部返回后再发布终态。
// 参数说明：
// - identity：已登记的无歧义单飞身份。
// - group：读取及回填的 Hash 键。
// - field：组内字段。
// - flight：被当前执行拥有的共享结果。
// - loader：只在缓存缺失时使用的同步回源函数。
// 返回：通过 flight 发布成功副本或失败；panic/Goexit 也结束责任，不泄漏原始异常正文。
func (s *managedGroupedState) execute(identity, group, field string, flight *groupedFlight, loader func(context.Context) ([]byte, error)) {
	ctx := flight.ctx
	var data []byte
	var err error
	returned := false
	defer func() {
		if recover() != nil {
			err = ErrGroupedExecutionPanic
		} else if !returned {
			err = ErrGroupedExecutionExited
		}
		if err == nil {
			err = ctx.Err()
		}
		s.mu.Lock()
		if err == nil {
			flight.data = data
		}
		flight.err = err
		// 等待者离开不会删除锁项，只有实际执行和所有 defer 收尾后才允许下一次回源。
		delete(s.flights, identity)
		s.inflight--
		close(flight.done)
		flight.cancel()
		s.finishIfDrained()
		s.mu.Unlock()
	}()
	data, err = s.cache.GetOrLoad(ctx, group, field, func(loadCtx context.Context) ([]byte, error) {
		// 关闭或期限到达后不再进入新的业务 loader，已进入者仍须真实退出。
		if err := loadCtx.Err(); err != nil {
			return nil, err
		}
		value, err := loader(loadCtx)
		if err != nil {
			return nil, err
		}
		if err := loadCtx.Err(); err != nil {
			return nil, err
		}
		if len(value) > s.config.MaxValueBytes {
			return nil, ErrGroupedValue
		}
		// 回填及共享结果持有自己的副本；复制期间仍要求 loader 提供稳定的原切片。
		return bytes.Clone(value), nil
	})
	if err == nil && len(data) > s.config.MaxValueBytes {
		err = ErrGroupedValue
	}
	returned = true
}

// InvalidateField 业务作用：在本 owner 的有限执行责任内删除字段。
// 参数说明：
// - ctx：删除操作的取消和期限。
// - group：Hash 完整键，与 field 合计最多 4096 字节。
// - field：要删除的字段。
// 返回：Redis 确认删除后成功，失败或未确认返回错误；不阻止旧 loader 后续回填。
func (g *ManagedGroupedCache) InvalidateField(ctx context.Context, group, field string) error {
	return g.invalidate(ctx, group, field, false)
}

// InvalidateGroup 业务作用：在本 owner 的有限执行责任内删除整个组。
// 参数说明：
// - ctx：删除操作的取消和期限。
// - group：最多 4096 字节的 Hash 完整键。
// 返回：Redis 确认删除后成功；不展开关联组，不构成与在途回填的顺序屏障。
func (g *ManagedGroupedCache) InvalidateGroup(ctx context.Context, group string) error {
	return g.invalidate(ctx, group, "", true)
}

// invalidate 业务作用：将同步失效纳入与共享加载相同的容量和关闭责任。
// 参数说明：
// - ctx：调用方取消与期限。
// - group：目标 Hash 键。
// - field：单字段失效目标。
// - whole：是否删除整个组。
// 返回：删除确认或错误；等待期限、关闭与 Redis 失败均不会提前释放尚未返回的命令责任。
func (g *ManagedGroupedCache) invalidate(ctx context.Context, group, field string, whole bool) error {
	if err := g.validateCall(ctx, group, field); err != nil {
		return err
	}
	s := g.state
	s.mu.Lock()
	if err := s.admissionError(ctx); err != nil {
		s.mu.Unlock()
		return err
	}
	if s.inflight == s.config.MaxInFlight {
		s.mu.Unlock()
		return ErrGroupedCacheFull
	}
	s.inflight++
	s.mu.Unlock()
	operation, cancel := context.WithTimeout(ctx, s.config.LoadTimeout)
	stop := context.AfterFunc(s.ctx, cancel)
	defer func() {
		stop()
		cancel()
		s.mu.Lock()
		s.inflight--
		s.finishIfDrained()
		s.mu.Unlock()
	}()
	if whole {
		return s.cache.InvalidateGroup(operation, group)
	}
	return s.cache.InvalidateField(operation, group, field)
}

// validateCall 业务作用：在分配单飞身份或访问 Redis 前拒绝无效调用。
// 参数说明：
// - ctx：必须存在且仍有效的请求 context。
// - group：组名原始字节。
// - field：字段原始字节。
// 返回：有效调用返回 nil；零句柄、缺失 context、取消或合计身份超限返回稳定错误。
func (g *ManagedGroupedCache) validateCall(ctx context.Context, group, field string) error {
	if g == nil || g.state == nil {
		return ErrGroupedCacheConfig
	}
	if ctx == nil {
		return ErrGroupedCacheContext
	}
	if len(group) > 4096 || len(field) > 4096-len(group) {
		return ErrGroupedIdentity
	}
	return ctx.Err()
}

// admissionError 业务作用：持有 owner 锁时复验关闭与调用取消，不执行外部动作。
// 参数说明：
// - ctx：当前准入的调用预算。
// 返回：已关闭优先返回关闭错误，否则返回当前取消原因或 nil。
func (s *managedGroupedState) admissionError(ctx context.Context) error {
	if s.closed {
		return ErrGroupedCacheClosed
	}
	return ctx.Err()
}

// detachWaiter 业务作用：归还当前等待者容量，不移除仍在执行的共享工作。
// 参数说明: 无。
// 返回：等待计数减少；关闭状态下最后一个真实责任退出时通知全部关闭观察者。
func (s *managedGroupedState) detachWaiter() {
	s.mu.Lock()
	s.waiters--
	s.finishIfDrained()
	s.mu.Unlock()
}

// finishIfDrained 业务作用：在 owner 锁内确认关闭后的执行及结果交付责任全部结束。
// 参数说明: 无。
// 返回：符合条件时发布一次关闭通知，尚有执行或等待者时保持依赖责任。
func (s *managedGroupedState) finishIfDrained() {
	if s.closed && s.inflight == 0 && s.waiters == 0 {
		s.doneOnce.Do(func() {
			close(s.done)
		})
	}
}

// StopAdmission 业务作用：永久撤销新缓存调用并协作取消已有共享执行。
// 参数说明: 无。
// 返回：不等待业务退出；所有复制句柄共同关闭，Redis 客户端仍由宿主保留到 Wait 完成。
func (g *ManagedGroupedCache) StopAdmission() {
	if g == nil || g.state == nil {
		return
	}
	s := g.state
	s.mu.Lock()
	// 先关闭准入，再向在途执行发出取消，避免关闭期间又登记新的依赖借用。
	s.closed = true
	s.finishIfDrained()
	s.mu.Unlock()
	s.cancel()
}

// Wait 业务作用：等待已经停止准入的 owner 完成全部实际执行和调用交付。
// 参数说明：
// - ctx：本次观察期限，取消后可以再次等待。
// 返回：真实排干后成功；观察取消不释放执行容量或关闭宿主 Redis 客户端。
func (g *ManagedGroupedCache) Wait(ctx context.Context) error {
	if g == nil || g.state == nil {
		return ErrGroupedCacheConfig
	}
	if ctx == nil {
		return ErrGroupedCacheContext
	}
	select {
	case <-g.state.done:
		return nil
	default:
	}
	select {
	case <-g.state.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close 业务作用：关闭缓存准入并等待同一份持续排干责任。
// 参数说明：
// - ctx：本次等待的取消和期限。
// 返回：完成真实排干后成功；超时可再次 Close，不从 loader 内同步等待自己的关闭。
func (g *ManagedGroupedCache) Close(ctx context.Context) error {
	if ctx == nil {
		return ErrGroupedCacheContext
	}
	g.StopAdmission()
	return g.Wait(ctx)
}

// Snapshot 业务作用：提供受管缓存当前执行、等待与回填写入事实。
// 参数说明: 无。
// 返回：受锁保护的并发状态及独立原子写入计数；零句柄表示关闭且无容量。
func (g *ManagedGroupedCache) Snapshot() ManagedGroupedCacheSnapshot {
	if g == nil || g.state == nil {
		return ManagedGroupedCacheSnapshot{Closed: true}
	}
	s := g.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return ManagedGroupedCacheSnapshot{
		Closed:         s.closed,
		InFlight:       s.inflight,
		Waiters:        s.waiters,
		Capacity:       s.config.MaxInFlight,
		WaiterCapacity: s.config.MaxWaiters,
		Writes:         s.cache.Stats(),
	}
}
