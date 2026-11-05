package cacheable

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"time"

	"github.com/dgraph-io/ristretto/v2"
)

var (
	ErrLocalConfig     = errors.New("local cache configuration invalid")
	ErrLocalContext    = errors.New("local cache context missing")
	ErrLocalClosed     = errors.New("local cache admission closed")
	ErrLocalFull       = errors.New("local cache operation capacity exhausted")
	ErrLocalSceneFull  = errors.New("local cache scene capacity exhausted")
	ErrLocalContract   = errors.New("local cache scene contract conflicts")
	ErrLocalKey        = errors.New("local cache identity invalid or too large")
	ErrLocalValue      = errors.New("local cache encoded value exceeds capacity")
	ErrLocalSuperseded = errors.New("local cache write invalidated or scene generation changed")
	ErrLocalGeneration = errors.New("local cache scene generation exhausted")
	ErrLocalLoadFull   = errors.New("local cache loader capacity exhausted")
	ErrLocalLoadPanic  = errors.New("local cache shared loader panicked")
	ErrLocalLoadExited = errors.New("local cache shared loader exited without returning")
)

// LocalCacheConfig 限定一个纯本地 owner 的场景、存储策略与同时使用者。
// 存储成本不是进程堆内存；编码/解码对象、策略元数据和已交付值另占内存。
type LocalCacheConfig struct {
	// MaxScenes 限制注册表；场景不因条目淘汰而注销。
	MaxScenes int
	// MaxEntries 通过每项最低成本约束策略内条目数，与全部场景共享。
	MaxEntries int
	// MaxCostBytes 限制策略账本成本；插入、淘汰切换期间可另持有一个待写条目。
	MaxCostBytes int64
	// MaxValueBytes 限制编码后的单值，编码器本身的临时分配不受此限。
	MaxValueBytes int
	// MaxKeyBytes 限制业务 key 原文，不包含框架的场景与代际前缀。
	MaxKeyBytes int
	// MaxOperations 限制正在读取、编码、解码、写入或失效的调用总数。
	MaxOperations int
	// MaxLoads 限制共享 loader 及其编码、回填收尾，不随等待者离开释放。
	MaxLoads int
	// LoadTimeout 从共享回源受理起计时，不继承首个调用方 context 的期限或值。
	LoadTimeout time.Duration
}

// LocalCacheSnapshot 提供 owner 准入、使用者和存储策略的观察值。
type LocalCacheSnapshot struct {
	Closed       bool
	Drained      bool
	Scenes       int
	Active       int
	Capacity     int
	Loading      int
	LoadCapacity int
	// Writing 包括已撤销回填权但正文尚未退出的写入，最多为操作额度加回源额度。
	Writing int
	// WriteKeys 只计仍有实际写入责任的内部身份，不保留历史失效墓碑。
	WriteKeys        int
	UsedCostBytes    int64
	MaxCostBytes     int64
	MaxEntries       int
	RefreshStarted   uint64
	RefreshSucceeded uint64
	RefreshFailed    uint64
	RefreshRejected  uint64
}

// LocalCache 拥有共享的 Ristretto 和有界场景注册表；复制句柄共享同一关闭状态。
// LocalScene 只借用缓存，不能关闭整个 owner；不安装 Redis 或全局 L1。
type LocalCache struct {
	state *localOwnerState
}

type localOwnerState struct {
	mu               sync.Mutex
	config           LocalCacheConfig
	cache            *ristretto.Cache[string, *localEntry]
	scenes           map[string]*localSceneState
	minCost          int64
	active           int
	closed           bool
	closing          bool
	drained          bool
	done             chan struct{}
	ctx              context.Context
	cancel           context.CancelFunc
	loading          int
	flights          map[string]*localFlight
	writes           map[string]map[*localWrite]struct{}
	writing          int
	refreshStarted   uint64
	refreshSucceeded uint64
	refreshFailed    uint64
	refreshRejected  uint64
}

type localSceneState struct {
	name       string
	valueType  reflect.Type
	config     LocalSceneConfig
	generation uint64
}

// DefaultLocalCacheConfig 业务作用：提供共享场景与存储预算的有限默认值。
// 参数说明: 无。
// 返回：128 场景、65536 策略条目、64 MiB 成本、1 MiB 单值、4096 字节 key、256 个操作及 64 个五秒回源。
func DefaultLocalCacheConfig() LocalCacheConfig {
	return LocalCacheConfig{
		MaxScenes:     128,
		MaxEntries:    65536,
		MaxCostBytes:  64 << 20,
		MaxValueBytes: 1 << 20,
		MaxKeyBytes:   4096,
		MaxOperations: 256,
		MaxLoads:      64,
		LoadTimeout:   5 * time.Second,
	}
}

// NewLocalCache 业务作用：建立脱离全局缓存及 Redis 的唯一纯本地资源 owner。
// 参数说明：
// - config：场景 1..4096、条目 1..1048576、成本 1024..1 GiB、单值 1..64 MiB、key 1..4096、操作与回源 1..65536，回源期限大于零且不超过 24 小时。
// 返回：配置有效且 Ristretto 建立后成功；失败不登记任何场景，成功后必须 Close。
func NewLocalCache(config LocalCacheConfig) (*LocalCache, error) {
	if config.MaxScenes < 1 || config.MaxScenes > 4096 || config.MaxEntries < 1 || config.MaxEntries > 1<<20 ||
		config.MaxCostBytes < 1024 || config.MaxCostBytes > 1<<30 || config.MaxValueBytes < 1 || config.MaxValueBytes > 64<<20 ||
		int64(config.MaxValueBytes) > config.MaxCostBytes || config.MaxKeyBytes < 1 || config.MaxKeyBytes > 4096 ||
		config.MaxOperations < 1 || config.MaxOperations > 65536 || config.MaxLoads < 1 || config.MaxLoads > 65536 ||
		config.LoadTimeout <= 0 || config.LoadTimeout > 24*time.Hour {
		return nil, ErrLocalConfig
	}
	cache, err := ristretto.NewCache(&ristretto.Config[string, *localEntry]{
		NumCounters:        int64(config.MaxEntries) * 10,
		MaxCost:            config.MaxCostBytes,
		BufferItems:        64,
		IgnoreInternalCost: true,
	})
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &LocalCache{
		state: &localOwnerState{
			config:  config,
			cache:   cache,
			scenes:  make(map[string]*localSceneState),
			minCost: (config.MaxCostBytes + int64(config.MaxEntries) - 1) / int64(config.MaxEntries),
			done:    make(chan struct{}),
			ctx:     ctx,
			cancel:  cancel,
			flights: make(map[string]*localFlight),
			writes:  make(map[string]map[*localWrite]struct{}),
		},
	}, nil
}

// begin 业务作用：在解码或写入前取得真实操作容量，并冻结本次场景代际。
// 参数说明：
// - ctx：当前调用的取消与期限。
// - scene：由同一 owner 注册的场景。
// - key：已经按业务规则构造的原始字符串。
// 返回：有效准入的代际；拒绝后不读取缓存或执行用户编码器。
func (s *localOwnerState) begin(ctx context.Context, scene *localSceneState, key string) (uint64, error) {
	if ctx == nil {
		return 0, ErrLocalContext
	}
	if len(key) > s.config.MaxKeyBytes {
		return 0, ErrLocalKey
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// 准入与关闭由同一把锁裁决，关闭完成后旧场景句柄不能重新取得依赖。
	if s.closed {
		return 0, ErrLocalClosed
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if s.active == s.config.MaxOperations {
		return 0, ErrLocalFull
	}
	s.active++
	return scene.generation, nil
}

// release 业务作用：在编码、解码或存储调用及其 defer 结束后归还真实操作责任。
// 参数说明: 无。
// 返回：减少活动数；关闭时最后一个使用者触发唯一底层收尾。
func (s *localOwnerState) release() {
	s.mu.Lock()
	s.active--
	s.startCloseIfDrained()
	s.mu.Unlock()
}

// startCloseIfDrained 业务作用：持有 owner 锁时，将底层关闭交给唯一持续收尾者。
// 参数说明: 无。
// 返回：仍有调用者或实际回源时不关闭；责任归零后启动一次 Ristretto 排干，实际完成才通知 Wait。
func (s *localOwnerState) startCloseIfDrained() {
	if !s.closed || s.active != 0 || s.loading != 0 || s.closing {
		return
	}
	s.closing = true
	// Ristretto Close 不允许与 Get/Set/Clear 交错，因此先确认调用者与共享执行都已真实退出。
	go s.closeStorage()
}

// closeStorage 业务作用：结束存储维护 goroutine 并发布真实关闭完成事实。
// 参数说明: 无。
// 返回：底层 Close 完成后发布 Drained；等待者的取消不影响本次收尾。
func (s *localOwnerState) closeStorage() {
	s.cache.Close()
	s.mu.Lock()
	s.drained = true
	close(s.done)
	s.mu.Unlock()
}

// StopAdmission 业务作用：永久撤销所有场景的新操作与新注册。
// 参数说明: 无。
// 返回：协作取消共享 loader，但不等待已有 loader/编码/解码退出；复制 owner 与旧场景句柄共同停止准入。
func (c *LocalCache) StopAdmission() {
	if c == nil || c.state == nil {
		return
	}
	s := c.state
	s.mu.Lock()
	s.closed = true
	s.startCloseIfDrained()
	s.mu.Unlock()
	s.cancel()
}

// Wait 业务作用：观察已停止 owner 的实际存储关闭，不把暂时空闲当作完成。
// 参数说明：
// - ctx：本次观察预算，取消后可以再次等待。
// 返回：真实关闭完成后成功；观察超时不释放仍执行中的操作容量。
func (c *LocalCache) Wait(ctx context.Context) error {
	if c == nil || c.state == nil {
		return ErrLocalConfig
	}
	if ctx == nil {
		return ErrLocalContext
	}
	select {
	case <-c.state.done:
		return nil
	default:
	}
	select {
	case <-c.state.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close 业务作用：停止新缓存调用，并等待同一份持续关闭责任。
// 参数说明：
// - ctx：本次等待预算，不作为底层关闭者的寿命。
// 返回：真实关闭后成功；超时可再次 Close，不在本 owner 的编码/解码回调中同步等待自身。
func (c *LocalCache) Close(ctx context.Context) error {
	if ctx == nil {
		return ErrLocalContext
	}
	c.StopAdmission()
	return c.Wait(ctx)
}

// Snapshot 业务作用：读取场景、活动容量和成本策略的当前事实。
// 参数说明: 无。
// 返回：关闭与活动数一致读取；UsedCostBytes 不含编码副本、策略元数据或调用方保留值。
func (c *LocalCache) Snapshot() LocalCacheSnapshot {
	if c == nil || c.state == nil {
		return LocalCacheSnapshot{
			Closed:  true,
			Drained: true,
		}
	}
	s := c.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return LocalCacheSnapshot{
		Closed:           s.closed,
		Drained:          s.drained,
		Scenes:           len(s.scenes),
		Active:           s.active,
		Capacity:         s.config.MaxOperations,
		Loading:          s.loading,
		LoadCapacity:     s.config.MaxLoads,
		Writing:          s.writing,
		WriteKeys:        len(s.writes),
		UsedCostBytes:    s.config.MaxCostBytes - s.cache.RemainingCost(),
		MaxCostBytes:     s.config.MaxCostBytes,
		MaxEntries:       s.config.MaxEntries,
		RefreshStarted:   s.refreshStarted,
		RefreshSucceeded: s.refreshSucceeded,
		RefreshFailed:    s.refreshFailed,
		RefreshRejected:  s.refreshRejected,
	}
}
