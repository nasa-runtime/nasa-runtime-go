package cacheable

import "context"

// Invalidate 业务作用：按广播中的精确身份删除本 owner 已登记场景的本地项，不新增场景或回传广播。
// 参数说明：
// - ctx：本次本地失效的准入与执行预算。
// - message：scene/key 原文，仅查找当前 owner，不读取全局 L1 或 Redis。
// 返回：未知场景无操作成功；已登记场景遵守操作容量和关闭门禁，删除同时撤销原写入回填权。
func (c *LocalCache) Invalidate(ctx context.Context, message InvalidationMessage) error {
	if c == nil || c.state == nil {
		return ErrLocalConfig
	}
	if ctx == nil {
		return ErrLocalContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s := c.state
	s.mu.Lock()
	// 广播只借用已登记场景，停止后的旧 owner 不因外来消息重新取得存储权限。
	if s.closed {
		s.mu.Unlock()
		return ErrLocalClosed
	}
	scene := s.scenes[message.Scene]
	s.mu.Unlock()
	if scene == nil {
		return nil
	}
	return s.remove(ctx, scene, message.Key)
}

// removeSharedKey 业务作用：在共享同一物理 Redis 来源的有限场景中，撤下同 key 的全部本地副本。
// 参数说明：
// - ctx：本次批量失效的准入预算。
// - key：完整 Redis key，也是各场景未经改写的本地 key。
// 返回：全部场景删除并撤销原写入权后成功；只保留实际写入的票据，不建立历史 key 别名表，不操作 Redis。
func (s *localOwnerState) removeSharedKey(ctx context.Context, key string) error {
	if ctx == nil {
		return ErrLocalContext
	}
	if len(key) > s.config.MaxKeyBytes {
		return ErrLocalKey
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// 与注册、发布及关闭共用锁；准入失败时不能只删除部分别名后返回成功。
	if s.closed {
		return ErrLocalClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.active == s.config.MaxOperations {
		return ErrLocalFull
	}
	s.active++
	defer func() {
		s.active--
		s.startCloseIfDrained()
	}()
	// 场景数由注册预算约束，遍历不会随历史 key 数量增长；同物理 key 的类型差异不保留旧副本。
	for _, scene := range s.scenes {
		identity := scene.identity(scene.generation, key)
		s.revokeWrites(identity)
		s.cache.Del(identity)
	}
	s.cache.Wait()
	return nil
}
