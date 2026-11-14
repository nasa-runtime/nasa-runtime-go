package namapper_core

import "context"

// MapperCacheLoadStage 表示原同步加载在哪个受控阶段完成或退出；零值不表示已执行。
type MapperCacheLoadStage uint8

const (
	MapperCacheStageAdmission MapperCacheLoadStage = iota + 1
	MapperCacheStageTTL
	MapperCacheStageRead
	MapperCacheStageFlight
	MapperCacheStageWait
	MapperCacheStageLoader
	MapperCacheStageValue
	MapperCacheStageWrite
	MapperCacheStageComplete
	MapperCacheStageValidate
)

// MapperCacheLoadReport 只保留本次阶段与loader调用事实，不持有context、原错误、编码或宿主值。
// LoaderCompleted表示同步loader已正常返回，包括返回错误；不证明数据库成功、提交或缓存写入。
type MapperCacheLoadReport struct {
	Stage           MapperCacheLoadStage
	LoaderStarted   bool
	LoaderCompleted bool
}

// GetOrLoadOptionalWithReport 业务作用：在原有界加载责任内交付明确失败阶段及loader执行事实，避免外层凭错误正文重放已开始的业务加载。
// 参数说明：
// - ctx：原调用预算，不刷新期限，不提前释放真实后端或loader责任。
// - key：完整来源及业务授权命名空间。
// - hashKey：原SQL与规范实际参数派生的字段。
// - ttlMilliseconds：入口冻结的原写入政策，可能命中或缺失时同样须合法。
// - loader：原同步回源；found为false时不得携带编码，错误优先且不作为其它等待者的共享结果。
// 返回：与GetOrLoadOptional相同的状态及原错误，同时交付仅属于本次调用的报告；报告不授予重试、关闭绕过或数据库提交权威。
func (c *SingleFlightMapperL2Cache) GetOrLoadOptionalWithReport(ctx context.Context, key, hashKey string, ttlMilliseconds *uint64, loader func(context.Context) ([]byte, bool, error)) (result MapperCacheLoad, report MapperCacheLoadReport, err error) {
	return c.getOrLoadOptionalWithReport(ctx, key, hashKey, ttlMilliseconds, loader, nil)
}

// getOrLoadOptionalWithReport 业务作用：让普通与候选校验入口共用原准入、同步加载、阶段证据和真实排干责任。
// 参数说明：
// - ctx：原执行预算，不续期或派生后台任务。
// - key：完整来源与授权域。
// - hashKey：原SQL与同源参数字段。
// - ttlMilliseconds：本次冻结的完整写入政策。
// - loader：原同步回源，明确缺失不写缓存。
// - validate：可选本次同步候选校验，nil保持原命中行为，不校验本次新加载结果。
// 返回：原状态、阶段与加载事实，全部后端、校验、loader及defer结束后才归还原责任，异常不触发重放。
func (c *SingleFlightMapperL2Cache) getOrLoadOptionalWithReport(ctx context.Context, key, hashKey string, ttlMilliseconds *uint64, loader func(context.Context) ([]byte, bool, error), validate func(context.Context, []byte) (bool, error)) (result MapperCacheLoad, report MapperCacheLoadReport, err error) {
	report.Stage = MapperCacheStageAdmission
	if loader == nil {
		observeMapperCache(ctx, true, ErrMapperCacheInvalid)
		return result, report, ErrMapperCacheInvalid
	}
	ttl := mapperCacheTTL(ttlMilliseconds)
	state, err := c.enter(ctx, key, hashKey, false)
	if err != nil {
		return result, report, err
	}
	defer state.leave()
	completed := false
	defer func() {
		observeMapperCache(ctx, completed, err)
	}()
	result, err = state.load(ctx, key, hashKey, ttl, loader, &report, validate)
	if err == nil {
		report.Stage = MapperCacheStageComplete
	}
	completed = true
	return result, report, err
}
