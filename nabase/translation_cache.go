package nabase

import (
	"context"
	"sync"
)

// TranslateCache 供翻译实例缓存成功译文。共享实例支持并发，外部缓存自行处理读取及写入失败。
type TranslateCache interface {
	// Get 业务作用：读取已保存的原业务语言组合及原文对应的译文。
	// 参数说明：
	// - ctx：所属翻译的剩余预算。
	// - key：由 TranslationCacheKey 生成的确切键。
	// 返回：已命中的译文及存在标志。缓存读取不可用时返回未命中。
	Get(ctx context.Context, key string) (string, bool)

	// Put 业务作用：保存已确认的成功译文供后续请求复用。
	// 参数说明：
	// - ctx：所属翻译的剩余预算。
	// - key：由 TranslationCacheKey 生成的确切键。
	// - value：已确认可用的原译文。
	// 返回：缓存操作真实退出，写入失败不影响成功的翻译。
	Put(ctx context.Context, key, value string)
}

// MemoryTranslateCache 持有进程内的译文。零值可用，实例创建后不得复制。
type MemoryTranslateCache struct {
	mu      sync.RWMutex
	entries map[string]string
}

// Get 业务作用：在本地读取已保存译文。
// 参数说明：
// - key：已归一语言及原文对应的确切键。
// 返回：原值及存在标志。
func (cache *MemoryTranslateCache) Get(_ context.Context, key string) (string, bool) {
	cache.mu.RLock()
	defer cache.mu.RUnlock()
	value, found := cache.entries[key]
	return value, found
}

// Put 业务作用：在本地发布当前确认的译文。
// 参数说明：
// - key：已归一语言及原文对应的确切键。
// - value：用于后续翻译的原值。
// 返回：写入或覆盖同键记录，锁释放后其它读取可见。
func (cache *MemoryTranslateCache) Put(_ context.Context, key, value string) {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.entries == nil {
		cache.entries = make(map[string]string)
	}
	cache.entries[key] = value
}

// Reload 业务作用：清空当前内存译文，以便后续未命中重新翻译。
// 参数说明: 无。
// 返回：清空锁保护下的原有条目。
func (cache *MemoryTranslateCache) Reload(context.Context) {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	clear(cache.entries)
}

// Len 业务作用：读取原内存缓存当前保存的条目数。
// 参数说明: 无。
// 返回：锁保护下的准确条目数量。
func (cache *MemoryTranslateCache) Len() int {
	cache.mu.RLock()
	defer cache.mu.RUnlock()
	return len(cache.entries)
}
