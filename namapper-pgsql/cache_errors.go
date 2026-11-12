package namapper_pgsql

import (
	"context"

	core "nasa/namapper-core"
)

// bypassCache 业务作用：仅为已识别的后端或codec失败启用冻结绕过政策，保留原预算并记录有限降级事实。
// 参数说明：
// - ctx：原Source已经接纳的预算，日志结束后仍须有效。
// - reason：包内固定的read、encode、write、decode或rewrite，不使用宿主错误或请求值。
// 返回：允许继续原一次SQL或交付已完整值时true；严格政策或取消返回false，不能用于准入、容量、TTL或SQL失败。
func (s *cachedQueryState[T]) bypassCache(ctx context.Context, reason string) bool {
	if s.errors != core.MapperCacheErrorsBypass || ctx.Err() != nil {
		return false
	}
	s.recordCacheEvent(core.MapperCacheEventBypass)
	if event := s.degraded.Failure(); event.Emit {
		queryLogger.WarnContext(ctx, "PostgreSQL Mapper cache bypassed", "operation", "cache_bypassed", "reason", reason, "source_generation", s.query.state.client.identity.Generation, "method_slot", s.query.state.slot, "suppressed", event.Suppressed)
	}
	return ctx.Err() == nil
}

// recoverCache 业务作用：在原缓存路径完整成功后结束本声明的降级观察，不把数据库绕过成功当成缓存恢复。
// 参数说明：
// - ctx：仍由原Source持有的任务与预算。
// 返回：曾降级时输出一次恢复INFO，不改变查询或事务结果。
func (s *cachedQueryState[T]) recoverCache(ctx context.Context) {
	if event := s.degraded.Recovery(); event.Emit {
		queryLogger.InfoContext(ctx, "PostgreSQL Mapper cache recovered", "operation", "cache_recovered", "source_generation", s.query.state.client.identity.Generation, "method_slot", s.query.state.slot, "suppressed", event.Suppressed)
	}
}
