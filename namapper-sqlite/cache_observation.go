package namappersqlite

import (
	"context"

	core "nasa/namapper-core"
)

// CacheEvents 业务作用：交付原client实际缓存决策与阶段的独立只读入口，不把缓存事件当作SQL尝试或最终交付数。
// 参数说明: 无。
// 返回：固定原方法目录的读者；零client拒绝，关闭来源后仍只读历史，不取得缓存或Source执行及关闭权限。
func (c *Client) CacheEvents() (*core.MapperCacheEventReader, error) {
	if c == nil || c.state == nil {
		return nil, ErrInvalid
	}
	return c.state.cacheEvents.Reader()
}

// CacheMetrics 业务作用：从原只读缓存观察域构造独立指标源，保留实际缓存事件与逻辑/原生统计的边界。
// 参数说明：
// - limits：完整方法目录及十二事件、每方法十三系列的正预算，不能省略零值事件满足不足容量。
// 返回：可显式导出结构化样本、Prometheus与中立桥的纯历史源；不安装全局出口、不读取缓存或执行SQL。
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

// recordCacheEvent 业务作用：在原查询已确认的挂点累计固定事件，不让请求字段或错误正文扩张观察状态。
// 参数说明：
// - event：包内已经确认的十二类事件之一，一次调用可以同时产生多类。
// 返回：只短内存累计原方法，不持SQL或缓存控制锁，不调用宿主、日志或改变执行结果。
func (s *cachedQueryState[T]) recordCacheEvent(event core.MapperCacheEvent) {
	_ = s.query.state.client.cacheEvents.Record(s.query.state.method, event)
}

// encode 业务作用：在原Source内记录当前codec编码的真实失败或异常，观察不改变原错误与完整执行责任。
// 参数说明：
// - ctx：原固定预算。
// - values：已完整受检的本次业务集合或首项。
// 返回：独立编码或原错误；异常沿原栈退出并只累计EncodeError，不重放SQL。
func (s *cachedQueryState[T]) encode(ctx context.Context, values []T) (encoded []byte, err error) {
	returned := false
	defer func() {
		if !returned || err != nil {
			s.recordCacheEvent(core.MapperCacheEventEncodeError)
		}
	}()
	encoded, err = s.codec.Encode(ctx, values)
	returned = true
	return encoded, err
}

// decode 业务作用：在原Source内记录候选codec解码的真实失败或异常，不遍历宿主错误推断数据库状态。
// 参数说明：
// - ctx：原固定预算。
// - encoded：已通过封套与完整Native预算的业务编码。
// 返回：原完整业务值、历史回写建议或原错误；失败及异常累计DecodeError，观察不取得SQL或回填资格。
func (s *cachedQueryState[T]) decode(ctx context.Context, encoded []byte) (values []T, rewrite bool, err error) {
	returned := false
	defer func() {
		if !returned || err != nil {
			s.recordCacheEvent(core.MapperCacheEventDecodeError)
		}
	}()
	values, rewrite, err = s.codec.Decode(ctx, encoded)
	returned = true
	return values, rewrite, err
}

// put 业务作用：在原Source中记录历史格式回写的完整确认、失败或异常，不推断后端副作用已经撤回。
// 参数说明：
// - ctx：原固定写回预算。
// - field：同源实际SQL参数生成的字段，不用于日志标签。
// - encoded：保留原形状和代际的完整受检封套。
// 返回：原Put结果；正常确认累计Put，其它累计PutError，不重放SQL或自动重试写入。
func (s *cachedQueryState[T]) put(ctx context.Context, field string, encoded []byte) (err error) {
	returned := false
	defer func() {
		if !returned || err != nil {
			s.recordCacheEvent(core.MapperCacheEventPutError)
		} else {
			s.recordCacheEvent(core.MapperCacheEventPut)
		}
	}()
	err = s.cache.Put(ctx, s.namespace, field, encoded, s.ttl)
	returned = true
	return err
}
