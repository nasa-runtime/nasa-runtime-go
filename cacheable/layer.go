package cacheable

import (
	"context"
	"errors"
	"math/rand"
	"reflect"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrCacheLayerConfig      = errors.New("cache layer configuration invalid")
	ErrCacheLayerContext     = errors.New("cache layer context required")
	ErrCacheLayerClosed      = errors.New("cache layer admission closed")
	ErrCacheLayerFull        = errors.New("cache layer execution capacity exhausted")
	ErrCacheLayerWaitersFull = errors.New("cache layer waiter capacity exhausted")
	ErrCacheLayerKey         = errors.New("cache layer key exceeds byte limit")
	ErrCacheLayerValue       = errors.New("cache layer value exceeds byte limit")
	ErrCacheLayerPanic       = errors.New("cache layer execution panicked")
	ErrCacheLayerExited      = errors.New("cache layer execution exited without returning")
)

// CacheLayerConfig 冻结扁平 Redis 缓存的 TTL、执行及交付容量。
type CacheLayerConfig struct {
	// CacheTTLSecs 正常值的基础 TTL 秒数，另外增加 0..1000 毫秒抖动。
	CacheTTLSecs int64
	// NullTTLSecs 精确空字节、null、[] 和 {} 使用的短 TTL 秒数，不包含 JSON 空字符串。
	NullTTLSecs int64
	// MaxInFlight 覆盖共享读取、回源、写入和删除实际返回前的责任。
	MaxInFlight int
	// MaxWaiters 限制尚未返回的 GetOrLoad 调用，不改变共享执行数量。
	MaxWaiters int
	// MaxValueBytes 为交付和回填写入的单值上限，不限制驱动接收或 loader 自行分配。
	MaxValueBytes int
	// LoadTimeout 从共享执行入场起固定，晚到等待者不延长，调用者取消不缩短。
	LoadTimeout time.Duration
}

// CacheLayerSnapshot 区分并发责任与累计 I/O 事实；累计项不组成同一时刻的事务快照。
type CacheLayerSnapshot struct {
	Closed         bool
	InFlight       int
	Waiters        int
	Capacity       int
	WaiterCapacity int
	Hits           uint64
	ReadFailures   uint64
	Loads          uint64
	WriteSuccesses uint64
	WriteFailures  uint64
}

// CacheLayer 管理扁平 Redis key 的共享加载与实际关闭责任；复制句柄共享同一状态。
// 不添加 scene/tenant 前缀，不拥有 Redis client，不提供跨节点单飞或迟到回填屏障。
type CacheLayer struct {
	owner   *ManagedGroupedCache
	backend *cacheLayerBackend
}

type cacheLayerBackend struct {
	// runtimeAssigned 在执行 owner 锁下写入，防止同一 L2 被多个两层实例分别关闭。
	runtimeAssigned bool
	client          redis.Cmdable
	config          CacheLayerConfig
	hits            atomic.Uint64
	readFailures    atomic.Uint64
	loads           atomic.Uint64
	writeSuccesses  atomic.Uint64
	writeFailures   atomic.Uint64
}

// DefaultCacheLayerConfig 业务作用：为扁平 L2 提供有限的执行、交付和存活默认值。
// 参数说明：无。
// 返回：正常 TTL 一小时、空值五秒、64 个执行、1024 个等待者、1 MiB 单值及五秒共享期限。
func DefaultCacheLayerConfig() CacheLayerConfig {
	return CacheLayerConfig{
		CacheTTLSecs:  3600,
		NullTTLSecs:   5,
		MaxInFlight:   64,
		MaxWaiters:    1024,
		MaxValueBytes: 1 << 20,
		LoadTimeout:   5 * time.Second,
	}
}

// NewCacheLayer 业务作用：用默认有限容量构造兼容入口的 L2 owner，非法装配立即拒绝。
// 参数说明：
// - client：宿主拥有的非 nil Redis 命令来源。
// - cacheTTLSecs：正常值 TTL，范围 1..31536000 秒。
// - nullTTLSecs：空值 TTL，范围 1..31536000 秒。
// 返回：可关闭的缓存；配置错误 panic，需要处理构造错误时使用 TryNewCacheLayer。
func NewCacheLayer(client redis.Cmdable, cacheTTLSecs, nullTTLSecs int64) *CacheLayer {
	config := DefaultCacheLayerConfig()
	config.CacheTTLSecs = cacheTTLSecs
	config.NullTTLSecs = nullTTLSecs
	layer, err := TryNewCacheLayer(client, config)
	if err != nil {
		panic(err)
	}
	return layer
}

// TryNewCacheLayer 业务作用：在外部操作之前冻结 L2 资源与容量合同。
// 参数说明：
// - client：由宿主关闭的非 nil Redis 来源，所有引用须保持到本 owner 排干。
// - config：TTL 1..365 天，执行 1..65536，等待者 1..1048576，单值 1..64 MiB，期限大于零且不超过 24 小时。
// 返回：有效配置返回独立 owner；非法配置返回错误，不访问 Redis、不安装全局缓存。
func TryNewCacheLayer(client redis.Cmdable, config CacheLayerConfig) (*CacheLayer, error) {
	if client == nil || (reflect.ValueOf(client).Kind() == reflect.Pointer && reflect.ValueOf(client).IsNil()) ||
		config.CacheTTLSecs < 1 || config.CacheTTLSecs > 365*24*3600 ||
		config.NullTTLSecs < 1 || config.NullTTLSecs > 365*24*3600 ||
		config.MaxInFlight < 1 || config.MaxInFlight > 65536 ||
		config.MaxWaiters < 1 || config.MaxWaiters > 1048576 ||
		config.MaxValueBytes < 1 || config.MaxValueBytes > 64<<20 ||
		config.LoadTimeout <= 0 || config.LoadTimeout > 24*time.Hour {
		return nil, ErrCacheLayerConfig
	}
	backend := &cacheLayerBackend{
		client: client,
		config: config,
	}
	ctx, cancel := context.WithCancel(context.Background())
	owner := &ManagedGroupedCache{
		state: &managedGroupedState{
			config: ManagedGroupedCacheConfig{
				MaxInFlight:   config.MaxInFlight,
				MaxWaiters:    config.MaxWaiters,
				MaxValueBytes: config.MaxValueBytes,
				LoadTimeout:   config.LoadTimeout,
			},
			cache:   backend,
			ctx:     ctx,
			cancel:  cancel,
			flights: make(map[string]*groupedFlight),
			done:    make(chan struct{}),
		},
	}
	return &CacheLayer{
		owner:   owner,
		backend: backend,
	}, nil
}

// GetOrLoad 业务作用：合并同 key 的有界实际读取和回源，等待者独立取消且不共享可变返回切片。
// 参数说明：
// - ctx：当前等待者的 context，不向共享 loader 传播其期限或 context 值。
// - key：最多 4096 字节的完整 Redis key；相同 key 的 loader 必须具有相同业务含义。
// - loader：同步返回原始字节的回源函数，返回切片在复制期间保持稳定，不派生无人等待的任务。
// 返回：当前调用者独占的结果；缓存失败可降级，loader/容量/取消/超限错误返回，等待取消不释放真实执行。
func (c *CacheLayer) GetOrLoad(ctx context.Context, key string, loader func(context.Context) ([]byte, error)) ([]byte, error) {
	if c == nil || c.owner == nil {
		return nil, ErrCacheLayerConfig
	}
	data, err := c.owner.GetOrLoad(ctx, key, "", loader)
	return data, cacheLayerError(err)
}

// Delete 业务作用：把显式 L2 删除计入与共享回源相同的实际执行容量。
// 参数说明：
// - ctx：删除调用期限，还受固定 LoadTimeout 与 owner 取消约束。
// - key：完整 Redis key，最多 4096 字节。
// 返回：Redis 确认后成功；失败或取消返回错误，不撤销已进入 loader 的后续回填资格。
func (c *CacheLayer) Delete(ctx context.Context, key string) error {
	if c == nil || c.owner == nil {
		return ErrCacheLayerConfig
	}
	return cacheLayerError(c.owner.InvalidateGroup(ctx, key))
}

// StopAdmission 业务作用：永久停止本 L2 的新调用，并协作取消已受理执行。
// 参数说明：无。
// 返回：不等待真实退出；复制句柄共同关闭，宿主须继续保留 Redis 直到 Wait 成功。
func (c *CacheLayer) StopAdmission() {
	if c != nil && c.owner != nil {
		c.owner.StopAdmission()
	}
}

// Wait 业务作用：重复观察已停止 owner 的实际读取、loader、回填、删除和结果交付排干。
// 参数说明：
// - ctx：本次等待期限，取消不释放执行责任。
// 返回：排干后成功；未停止或仍有实际工作时继续等待，期限耗尽可再次调用。
func (c *CacheLayer) Wait(ctx context.Context) error {
	if c == nil || c.owner == nil {
		return ErrCacheLayerConfig
	}
	return cacheLayerError(c.owner.Wait(ctx))
}

// Close 业务作用：撤销 L2 准入并等待同一持续排干过程。
// 参数说明：
// - ctx：本次观察期限，不能从 loader 内等待自身关闭。
// 返回：真实责任归零后成功；超时可重复 Close，不关闭宿主 Redis 或全局 L1。
func (c *CacheLayer) Close(ctx context.Context) error {
	if c == nil || c.owner == nil {
		return ErrCacheLayerConfig
	}
	return cacheLayerError(c.owner.Close(ctx))
}

// Snapshot 业务作用：观察本 L2 的并发责任与缓存 I/O 事实，不触发远端健康探测。
// 参数说明：无。
// 返回：并发状态与独立累计计数；关闭不表示原全局 L1 或其它 owner 已退出。
func (c *CacheLayer) Snapshot() CacheLayerSnapshot {
	if c == nil || c.owner == nil {
		return CacheLayerSnapshot{Closed: true}
	}
	state := c.owner.Snapshot()
	return CacheLayerSnapshot{
		Closed:         state.Closed,
		InFlight:       state.InFlight,
		Waiters:        state.Waiters,
		Capacity:       state.Capacity,
		WaiterCapacity: state.WaiterCapacity,
		Hits:           c.backend.hits.Load(),
		ReadFailures:   c.backend.readFailures.Load(),
		Loads:          c.backend.loads.Load(),
		WriteSuccesses: state.Writes.WriteSuccesses,
		WriteFailures:  state.Writes.WriteFailures,
	}
}

// GetOrLoad 业务作用：在已取得执行责任内读取扁平 key，缺失或缓存故障时回源并尝试有限 TTL 回填。
// 参数说明：
// - ctx：独立共享执行期限。
// - key：完整 Redis key。
// - field：扁平后端必须为空，不作为 Redis 字段。
// - loader：已包装容量、取消和结果副本检查的回源函数。
// 返回：命中或回源原文；读故障可降级，写失败只记观测，取消和正文超限不触发后续回填。
func (b *cacheLayerBackend) GetOrLoad(ctx context.Context, key, field string, loader func(context.Context) ([]byte, error)) ([]byte, error) {
	if field != "" {
		return nil, ErrCacheLayerConfig
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	value, err := b.client.Get(ctx, key).Result()
	if err == nil {
		if len(value) > b.config.MaxValueBytes {
			return nil, ErrCacheLayerValue
		}
		b.hits.Add(1)
		return []byte(value), nil
	}
	if err != redis.Nil {
		b.readFailures.Add(1)
	}
	// 缓存故障允许降级，但 owner 取消或共享期限耗尽后不能再发起业务回源。
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.loads.Add(1)
	payload, err := loader(ctx)
	if err != nil {
		return nil, err
	}
	if payload == nil {
		payload = []byte{}
	}
	ttl := time.Duration(b.config.NullTTLSecs) * time.Second
	if !isEmptyPayload(payload) {
		ttl = time.Duration(b.config.CacheTTLSecs)*time.Second + time.Duration(rand.Int63n(1001))*time.Millisecond
	}
	// loader 已经实际返回，但关闭或期限到达后不能再主动发布缓存副本。
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := b.client.Set(ctx, key, payload, ttl).Err(); err != nil {
		b.writeFailures.Add(1)
	} else {
		b.writeSuccesses.Add(1)
	}
	return payload, nil
}

// InvalidateField 业务作用：使通用执行 owner 在扁平后端只接受完整 key 删除。
// 参数说明：
// - ctx：实际删除期限。
// - key：完整 key。
// - field：必须为空，扁平后端不支持 Hash 字段。
// 返回：空字段转入完整删除；其它输入拒绝，不猜测物理键布局。
func (b *cacheLayerBackend) InvalidateField(ctx context.Context, key, field string) error {
	if field != "" {
		return ErrCacheLayerConfig
	}
	return b.InvalidateGroup(ctx, key)
}

// InvalidateGroup 业务作用：将已准入的扁平 key 删除交给冻结的 Redis 来源。
// 参数说明：
// - ctx：实际操作期限。
// - key：完整 Redis key。
// 返回：原始 DEL 结果；未知结果不证明未删除，也不构成迟到回填屏障。
func (b *cacheLayerBackend) InvalidateGroup(ctx context.Context, key string) error {
	return b.client.Del(ctx, key).Err()
}

// Stats 业务作用：向共用执行 owner 提供缓存写入确认与失败计数。
// 参数说明：无。
// 返回：独立原子采集的累计计数；未知写入失败不等于 Redis 未改变。
func (b *cacheLayerBackend) Stats() GroupedCacheStats {
	return GroupedCacheStats{
		WriteSuccesses: b.writeSuccesses.Load(),
		WriteFailures:  b.writeFailures.Load(),
	}
}

// cacheLayerError 业务作用：将共用执行器的容量和生命周期拒绝映射为扁平缓存公开合同。
// 参数说明：
// - err：执行器或业务原始错误。
// 返回：框架拒绝使用 CacheLayer 错误，其余业务、context 和 Redis 错误保持原值。
func cacheLayerError(err error) error {
	switch err {
	case ErrGroupedCacheConfig:
		return ErrCacheLayerConfig
	case ErrGroupedCacheContext:
		return ErrCacheLayerContext
	case ErrGroupedCacheClosed:
		return ErrCacheLayerClosed
	case ErrGroupedCacheFull:
		return ErrCacheLayerFull
	case ErrGroupedWaitersFull:
		return ErrCacheLayerWaitersFull
	case ErrGroupedIdentity:
		return ErrCacheLayerKey
	case ErrGroupedValue:
		return ErrCacheLayerValue
	case ErrGroupedExecutionPanic:
		return ErrCacheLayerPanic
	case ErrGroupedExecutionExited:
		return ErrCacheLayerExited
	default:
		return err
	}
}
