package cacheable

import "context"

// Invalidate 业务作用：按广播中的精确身份删除本 owner 已登记场景的本地项，不新增场景或回传广播。
// 参数说明：
// - ctx：本次本地失效的准入与执行预算。
// - message：scene/key 原文，仅查找当前 owner，不读取全局 L1 或 Redis。
// 返回：未知场景无操作成功；已登记场景遵守操作容量、key 长度和关闭门禁，不阻止旧 loader 晚到回填。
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
