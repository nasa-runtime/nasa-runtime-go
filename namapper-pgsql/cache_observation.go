package namapper_pgsql

import core "nasa/namapper-core"

// CacheEvents 业务作用：交付本client实际缓存事件的独立只读入口，不把命中、绕过或回填事件当作SQL尝试。
// 参数说明: 无。
// 返回：固定原方法目录及计数域的读者；零值client拒绝，不取得缓存或Source的执行、修改或关闭资格。
func (c *Client) CacheEvents() (*core.MapperCacheEventReader, error) {
	if c == nil || c.state == nil {
		return nil, ErrInvalid
	}
	return c.state.cacheEvents.Reader()
}

// recordCacheEvent 业务作用：在原方法已经确认的挂点累计固定事件，观察不改变SQL、缓存或事务结果。
// 参数说明：
// - method：本client冻结目录内的原方法。
// - event：包内已经确认的固定缓存事件。
// 返回：只修改原统计单元，不调用宿主、不输出错误正文或授予执行权限。
func (s *clientState) recordCacheEvent(method core.MapperMethod, event core.MapperCacheEvent) {
	_ = s.cacheEvents.Record(method, event)
}

// recordCacheEvent 业务作用：把缓存阶段事实固定到原查询client与方法，不按运行期key另建标签。
// 参数说明：
// - event：本次挂点已经确认的固定事件。
// 返回：累计原方法计数，不持缓存或SQL控制锁，不改变执行结果。
func (s *cachedQueryState[T]) recordCacheEvent(event core.MapperCacheEvent) {
	s.query.state.client.recordCacheEvent(s.query.state.method, event)
}
