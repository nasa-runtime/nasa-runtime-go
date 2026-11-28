package napp

import (
	"context"

	"nasa/cacheable"
)

// GetOrLoadGroupedCacheJSON 业务作用：在原应用和 Redis 来源共同许可内读取或回填类型化 JSON 值。
// 参数说明：
// - ctx：完整缓存调用的原期限。
// - cache：当前应用命名缓存句柄。
// - group：原 Redis Hash 键。
// - field：组内确切字段；同一身份的读取方须共享兼容的 JSON 类型。
// - loader：返回可编码数据的同步回源函数。
// 返回：独立类型化值或原业务错误。旧值无法解码时按未命中处理，停止后拒绝新受理。
func GetOrLoadGroupedCacheJSON[T any](ctx context.Context, cache *ManagedGroupedCache, group, field string,
	loader func(context.Context) (T, error)) (T, error) {
	var value T
	err := cache.use(ctx, func(grouped *cacheable.GroupedCache) error {
		result, err := cacheable.GetOrLoadGroupedJSON(ctx, grouped, group, field, loader)
		value = result
		return err
	})
	return value, err
}
