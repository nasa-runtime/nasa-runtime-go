package cacheable

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrCacheNotInitialized = errors.New("global cache runtime not initialized")
	ErrCacheRuntimeBusy    = errors.New("global cache runtime is active or draining")
	globalCache            struct {
		sync.Mutex
		current *CacheRuntime
	}
)

// StartCacheRuntime 业务作用：原子安装一个独占全局槽位的受管两层缓存。
// 参数说明：
// - client：宿主拥有的 Redis 来源，保留到实例排干。
// - config：两层容量与期限合同。
// 返回：构造成功才开放全局 Cached/Invalidate；重复安装或仍在排干时拒绝，失败不占槽位。
func StartCacheRuntime(client redis.Cmdable, config CacheRuntimeConfig) (*CacheRuntime, error) {
	globalCache.Lock()
	defer globalCache.Unlock()
	if globalCache.current != nil {
		return nil, ErrCacheRuntimeBusy
	}
	owner, err := NewCacheRuntime(client, config)
	if err != nil {
		return nil, err
	}
	installGlobalCache(owner)
	return owner, nil
}

// Init 业务作用：将独立 L2 的关闭权移交默认本地配置的全局两层实例。
// 参数说明：
// - layer：未移交、未关闭的 L2；成功后宿主通过 CloseCache 收尾，不再独立关闭 layer。
// 返回：成功返回 nil；空来源、重复安装或重复移交返回错误，失败时原 L2 仍由调用方拥有。
func Init(layer *CacheLayer) error {
	globalCache.Lock()
	defer globalCache.Unlock()
	if globalCache.current != nil {
		return ErrCacheRuntimeBusy
	}
	owner, err := newCacheRuntimeFromLayer(layer, DefaultLocalCacheConfig())
	if err != nil {
		return err
	}
	installGlobalCache(owner)
	return nil
}

// installGlobalCache 业务作用：在全局锁内发布完整实例，绑定只有原实例能释放的关闭槽位。
// 参数说明：
// - owner：尚未对外发布的完整两层实例。
// 返回：无返回值；排干回调只清除相同状态，不让旧句柄撤下后来实例。
func installGlobalCache(owner *CacheRuntime) {
	owner.state.onDrain = func(state *cacheRuntimeState) {
		globalCache.Lock()
		defer globalCache.Unlock()
		if globalCache.current != nil && globalCache.current.state == state {
			globalCache.current = nil
		}
	}
	globalCache.current = owner
}

// currentCache 业务作用：为一次全局调用冻结目标实例，不在操作中途借用后来安装的来源。
// 参数说明：无。
// 返回：当前实例句柄；没有实例返回 nil，取得句柄后仍由具体层复验关闭门禁。
func currentCache() *CacheRuntime {
	globalCache.Lock()
	defer globalCache.Unlock()
	return globalCache.current
}

// Cached 业务作用：通过受管全局实例读取独立 JSON 值，冻结场景类型、硬过期及软刷新合同。
// 参数说明：
// - ctx：本次读取者的独立等待期限，不传递为共享 loader 寿命。
// - scene：1..128 字节有效 UTF-8 场景原文，同名必须使用同类型与相同参数。
// - key：完整 Redis key，同时作为该场景本地 key，不自动加入租户前缀。
// - refreshMs：软刷新毫秒阈值；零关闭，启用时必须小于 expireMs。
// - expireMs：正硬过期毫秒数，最多 365 天，不是数据源最大年龄。
// - loader：同步业务回源，遵守 owner context，返回值可 JSON 编解码。
// 返回：独立值或明确错误；未初始化返回错误，参数/类型冲突不再沿用首次隐式合同。
func Cached[T any](ctx context.Context, scene, key string, refreshMs, expireMs int64, loader func(context.Context) (T, error)) (T, error) {
	var zero T
	if ctx == nil {
		return zero, ErrLocalContext
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if loader == nil || expireMs <= 0 || expireMs > int64(365*24*time.Hour/time.Millisecond) || refreshMs < 0 || refreshMs >= expireMs {
		return zero, ErrLocalConfig
	}
	owner := currentCache()
	if owner == nil {
		return zero, ErrCacheNotInitialized
	}
	config := LocalSceneConfig{
		ExpireAfter:  time.Duration(expireMs) * time.Millisecond,
		RefreshAfter: time.Duration(refreshMs) * time.Millisecond,
	}
	if refreshMs > 0 {
		config.RetryAfter = time.Duration(min(int64(1000), expireMs)) * time.Millisecond
	}
	registered, err := RegisterCacheScene[T](owner, scene, config)
	if err != nil {
		return zero, err
	}
	return registered.GetOrLoad(ctx, key, loader)
}

// Invalidate 业务作用：在同一全局实例先删除同 key 的全部本地场景副本，再删除 L2 并尽力提交广播。
// 参数说明：
// - ctx：两层删除的调用预算，广播使用自己的有限原始期限。
// - scene：广播携带的来源场景原文，本实例按共享物理 key 删除所有场景别名。
// - key：完整 Redis key，同时作为场景 key。
// 返回：本地或 L2 失败返回错误，不发广播；成功不证明广播受理或远端失效完成。
// 本地删除撤销已登记写入的回填权；L2 仍可能迟到写入，远端别名处理取决于其接收合同。
func Invalidate(ctx context.Context, scene, key string) error {
	owner := currentCache()
	if owner == nil {
		return ErrCacheNotInitialized
	}
	// 本地删除失败不能被隐藏为共享失效成功；后续操作始终使用同一原实例。
	if err := owner.ApplyInvalidation(ctx, InvalidationMessage{
		Scene: scene,
		Key:   key,
	}); err != nil {
		return err
	}
	if err := owner.state.layer.Delete(ctx, key); err != nil {
		return err
	}
	publishInvalidate(scene, key)
	return nil
}

// CloseCache 业务作用：撤销当前全局实例的准入并等待两层真实排干，保留未完成实例的全局槽位。
// 参数说明：
// - ctx：本次等待期限，超时可以再次调用。
// 返回：没有实例或当前实例全部退出时成功；超时不允许覆盖仍持有依赖的旧实例。
func CloseCache(ctx context.Context) error {
	if ctx == nil {
		return ErrLocalContext
	}
	owner := currentCache()
	if owner == nil {
		return nil
	}
	return owner.Close(ctx)
}

// GlobalCacheSnapshot 业务作用：观察全局槽位当前实例的两层容量和关闭进展。
// 参数说明：无。
// 返回：存在实例时返回快照与 true；false 只表示没有全局实例，不推断独立实例或广播已经关闭。
func GlobalCacheSnapshot() (CacheRuntimeSnapshot, bool) {
	owner := currentCache()
	if owner == nil {
		return CacheRuntimeSnapshot{}, false
	}
	return owner.Snapshot(), true
}

// isEmptyPayload 业务作用：按共享原文字节合同选择空结果短 TTL，不重新解释业务 JSON。
// 参数说明：
// - b：已编码的完整缓存正文。
// 返回：精确 []、null、{} 或空字节为 true；带空白或 JSON 空字符串使用正常 TTL。
func isEmptyPayload(b []byte) bool {
	switch string(b) {
	case "[]", "null", "{}", "":
		return true
	default:
		return false
	}
}
