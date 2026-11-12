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

// CacheMetrics 业务作用：从本client实际使用的原缓存统计域构造独立指标源，避免宿主用同名新目录拼接标签和计数。
// 参数说明：
// - limits：覆盖原完整方法目录及十二类事件的系列预算，每方法需要十三条系列。
// 返回：只读结构化指标源，可显式导出Prometheus或中立快照；零值client或不足预算拒绝，不执行SQL或安装全局出口。
func (c *Client) CacheMetrics(limits core.MapperMetricsLimits) (*core.MapperCacheMetricsSource, error) {
	reader, err := c.CacheEvents()
	if err != nil {
		return nil, err
	}
	return core.NewMapperCacheMetricsSource(core.MapperCacheMetricsConfig{
		Reader: reader,
		Limits: limits,
	})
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
