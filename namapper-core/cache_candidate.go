package namapper_core

import (
	"bytes"
	"context"
)

// GetOrLoadOptionalValidatedWithReport 业务作用：在原同步合并加载责任内校验缓存候选，隔离过期代际或其它不再可用的编码而不重放加载器。
// 参数说明：
// - ctx：原调用预算，覆盖后端、候选校验、许可等待、加载、写回与实际defer。
// - key：已固定的完整来源和业务授权命名空间。
// - hashKey：同一次最终SQL与实际绑定派生的字段。
// - ttlMilliseconds：入口冻结的完整TTL政策，命中或候选拒绝同样先验证。
// - validate：非nil同步校验，接收独立候选副本；false且无错误视为未命中，错误或异常不转为加载，不得递归等待同字段。
// - loader：本调用同步回源，只有首读和许可后复读都无可用候选时调用一次，明确缺失不写缓存。
// 返回：原命中、等待后命中、完成加载或缺失及独立阶段报告；只校验实际后端候选，不重验或重放本次新加载值，不授予数据库或关闭权限。
func (c *SingleFlightMapperL2Cache) GetOrLoadOptionalValidatedWithReport(ctx context.Context, key, hashKey string, ttlMilliseconds *uint64, validate func(context.Context, []byte) (bool, error), loader func(context.Context) ([]byte, bool, error)) (MapperCacheLoad, MapperCacheLoadReport, error) {
	if validate == nil {
		observeMapperCache(ctx, true, ErrMapperCacheInvalid)
		return MapperCacheLoad{}, MapperCacheLoadReport{Stage: MapperCacheStageAdmission}, ErrMapperCacheInvalid
	}
	return c.getOrLoadOptionalWithReport(ctx, key, hashKey, ttlMilliseconds, loader, validate)
}

// readValidated 业务作用：在完整读取与字节预算成立后同步检查独立候选，校验失败不把潜在错误冒充缓存未命中。
// 参数说明：
// - ctx：本次原预算，校验返回后继续复验。
// - key：原命名空间。
// - hashKey：原查询字段。
// - report：本次阶段报告，可为nil，不保留材料或宿主引用。
// - validate：可选候选校验，nil沿用原命中合同，回调在任何控制锁之外执行。
// 返回：完整独立候选及可用标记；拒绝候选为空且未命中，错误不交付材料，宿主修改副本不改变后端或交付编码。
func (s *singleFlightMapperCacheState) readValidated(ctx context.Context, key, hashKey string, report *MapperCacheLoadReport, validate func(context.Context, []byte) (bool, error)) ([]byte, bool, error) {
	value, found, err := s.read(ctx, key, hashKey, report)
	if err != nil || !found || validate == nil {
		return value, found, err
	}
	if report != nil {
		report.Stage = MapperCacheStageValidate
	}
	// 候选只作为校验输入，保留原独立编码，避免校验动作把材料改写后伪装为后端已确认的值。
	candidate := bytes.Clone(value)
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	accepted, err := validate(ctx, candidate)
	if err = mapperCacheResult(ctx, err); err != nil {
		return nil, false, err
	}
	if !accepted {
		return nil, false, nil
	}
	return value, true, nil
}
