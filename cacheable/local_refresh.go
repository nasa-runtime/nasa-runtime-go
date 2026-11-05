package cacheable

import (
	"context"
	"time"
)

// GetRefresh 业务作用：在硬过期前返回可用旧值并有界触发刷新，硬过期后等待共享回源。
// 参数说明：
// - ctx：本调用的等待与交付预算，不传递给共享 loader。
// - key：业务 key 原文，同一身份的 loader 必须具有相同业务和授权语义。
// - syncReload：仅抢到刷新权的当前调用等待新值，其它刷新窗口内的读取者返回旧值。
// - loader：遵守 owner context 的同步业务回源；返回值在编码完成前保持稳定。
// 返回：独立解码值及存在标记；刷新失败仅在原条目仍有效时回退，缺失或硬过期失败返回错误。
func (c *LocalScene[T]) GetRefresh(ctx context.Context, key string, syncReload bool, loader func(context.Context) (T, bool, error)) (T, bool, error) {
	var zero T
	if c == nil || c.owner == nil || c.scene == nil || loader == nil || c.scene.config.RefreshAfter == 0 {
		return zero, false, ErrLocalConfig
	}
	s := c.owner
	generation, err := s.begin(ctx, c.scene, key)
	if err != nil {
		return zero, false, err
	}
	defer s.release()
	identity := c.scene.identity(generation, key)
	s.mu.Lock()
	// 准备刷新前复验准入与代际，不让已撤销的视图取得新的回源责任。
	if s.closed {
		s.mu.Unlock()
		return zero, false, ErrLocalClosed
	}
	if err := ctx.Err(); err != nil {
		s.mu.Unlock()
		return zero, false, err
	}
	if generation != c.scene.generation {
		s.mu.Unlock()
		return zero, false, ErrLocalSuperseded
	}
	stale := s.lookup(identity)
	if stale == nil {
		s.mu.Unlock()
		return c.loadAccepted(ctx, key, generation, loader)
	}
	if time.Now().Before(stale.nextRefreshAttempt) || s.flights[identity] != nil {
		s.mu.Unlock()
		return decodeLocalEntry[T](ctx, stale)
	}
	if s.loading == s.config.MaxLoads {
		s.refreshRejected++
		stale.nextRefreshAttempt = time.Now().Add(c.scene.config.RetryAfter)
		s.mu.Unlock()
		return decodeLocalEntry[T](ctx, stale)
	}
	execution, cancel := context.WithTimeout(s.ctx, s.config.LoadTimeout)
	flight := &localFlight{
		ctx:    execution,
		cancel: cancel,
		done:   make(chan struct{}),
		stale:  stale,
		write:  s.reserveWrite(identity),
	}
	s.flights[identity] = flight
	s.loading++
	s.refreshStarted++
	go executeLocalLoad(s, c.scene, generation, identity, flight, loader)
	s.mu.Unlock()
	if !syncReload {
		return decodeLocalEntry[T](ctx, stale)
	}
	entry, err := waitLocalFlight(ctx, flight)
	if err == nil {
		return decodeLocalEntry[T](ctx, entry)
	}
	if callErr := ctx.Err(); callErr != nil {
		return zero, false, callErr
	}
	s.mu.Lock()
	// 刷新可能跨越硬过期、显式失效或关闭；仅当前仍可用的同一旧条目有回退资格。
	eligible := !s.closed && c.scene.generation == generation && s.lookup(identity) == stale
	s.mu.Unlock()
	if eligible {
		return decodeLocalEntry[T](ctx, stale)
	}
	return zero, false, err
}
