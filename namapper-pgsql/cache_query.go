package namapper_pgsql

import (
	"context"
	"log/slog"
	"strings"

	"nasa/nalog"
	core "nasa/namapper-core"
	"nasa/natx"
)

type CachedQueryConfig[T any] struct {
	Cache         *core.SingleFlightMapperL2Cache
	Codec         *core.CacheCodec[[]T]
	Catalog       *core.MapperCacheCatalog
	Namespace     string
	TTLMillis     *uint64
	Parameters    []core.CacheSQLParameter
	CacheErrors   core.MapperCacheErrorPolicy
	HashKeySuffix *string
}

// CachedQuery 在原普通来源借用中读取固定集合缓存；原事务路径直接执行查询，不读写共享缓存。
type CachedQuery[T any] struct {
	state *cachedQueryState[T]
}

type cachedQueryState[T any] struct {
	query     Query[T]
	cache     core.SingleFlightMapperL2Cache
	codec     core.CacheCodec[[]T]
	namespace string
	ttl       *uint64
	bindings  core.CacheSQLBindings
	suffix    *core.CacheSQLSuffix
	maximum   int
	errors    core.MapperCacheErrorPolicy
	degraded  nalog.EventGate
}

// NewCachedQuery 业务作用：把auto或never集合查询与固定参数合同、原缓存、类型codec及完整授权域冻结为独立声明。
// 参数说明：
// - ctx：独立启动context，不允许SQL作用域，冻结声明后才读取宿主预算。
// - query：原固定PostgreSQL来源的集合查询，模式为auto或never。
// - config：原owner、有效集合codec、HasCachedQuery固定目录项、完整postgresql来源业务域、可选TTL、精确且不含CacheSQLUint64的Parameters、CacheErrors及可选HashKeySuffix位置模板。
// 返回：只缓存集合Run的独立句柄；不执行SQL或缓存，不提供单行、标量或流缓存，关闭owner仍在实际调用时拒绝。
func NewCachedQuery[T any](ctx context.Context, query *Query[T], config CachedQueryConfig[T]) (*CachedQuery[T], error) {
	return newCachedQuery(ctx, query, config, false, false)
}

// newCachedQuery 业务作用：冻结集合或首行缓存的共同原来源和参数合同，不复制已有日志门禁或改写原查询状态。
// 参数说明：
// - ctx：独立启动预算与任务身份。
// - query：原不可变SQL与行映射声明。
// - config：完整缓存、codec、目录、固定参数、可选显式后缀及错误政策。
// - first：首行入口只接受零或一项编码结果，普通集合沿用原MaxRows。
// - scalar：是否要求原查询声明单列标量，保持结果形状与实际SQL门禁一致。
// 返回：独立缓存声明，构造不执行SDK或SQL，不转授事务内共享缓存能力。
func newCachedQuery[T any](ctx context.Context, query *Query[T], config CachedQueryConfig[T], first, scalar bool) (*CachedQuery[T], error) {
	if ctx == nil || query == nil || query.state == nil || config.Cache == nil || config.Codec == nil || config.Catalog == nil {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	frozenQuery, cache, codec, catalog := *query, *config.Cache, *config.Codec, *config.Catalog
	state := frozenQuery.state
	if state.binds != len(config.Parameters) || state.scalar != scalar || state.mode != "auto" && state.mode != "never" || !strings.HasPrefix(config.Namespace, "postgresql:"+state.client.identity.Name+":") || config.CacheErrors != core.MapperCacheErrorsStrict && config.CacheErrors != core.MapperCacheErrorsBypass {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	bindings, err := core.NewCacheSQLBindings(config.Parameters)
	if err != nil {
		observePreparation(ctx, false)
		return nil, err
	}
	for _, parameter := range config.Parameters {
		// PostgreSQL没有完整uint64参数类型，不能借缓存命中接受原驱动无法履行的数值合同。
		if parameter.Kind == core.CacheSQLUint64 {
			observePreparation(ctx, false)
			return nil, ErrInvalid
		}
	}
	var suffix *core.CacheSQLSuffix
	if config.HashKeySuffix != nil {
		suffix, err = core.NewCacheSQLSuffix(bindings, *config.HashKeySuffix)
		if err != nil {
			observePreparation(ctx, false)
			return nil, err
		}
	}
	if err := codec.Validate(); err != nil {
		observePreparation(ctx, false)
		return nil, err
	}
	if _, err := cache.Snapshot(); err != nil {
		observePreparation(ctx, false)
		return nil, err
	}
	metadata, err := catalog.Metadata()
	if err != nil {
		observePreparation(ctx, false)
		return nil, err
	}
	declared := false
	for _, row := range metadata {
		if row.Namespace == config.Namespace && row.HasCachedQuery {
			declared = true
			break
		}
	}
	if !declared {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	_, err = core.CacheHashKey(state.sql, nil)
	if err != nil {
		observePreparation(ctx, false)
		return nil, err
	}
	binding := &cachedQueryState[T]{
		query:     frozenQuery,
		cache:     cache,
		codec:     codec,
		namespace: strings.Clone(config.Namespace),
		bindings:  *bindings,
		suffix:    suffix,
		maximum:   state.maximum,
		errors:    config.CacheErrors,
	}
	if first {
		binding.maximum = 1
	}
	if config.TTLMillis != nil {
		ttl := *config.TTLMillis
		binding.ttl = &ttl
	}
	// 原来源、缓存与业务域已固定，启动context不能在回调中替换本次声明或借用已有事务。
	if err := natx.RequireIndependentContext(ctx); err != nil {
		observePreparation(ctx, false)
		return nil, err
	}
	observePreparation(ctx, true)
	operation, message := "cached_query_bound", "PostgreSQL Mapper cached collection bound"
	if first {
		operation, message = "cached_first_query_bound", "PostgreSQL Mapper cached first row bound"
	}
	if scalar {
		operation, message = "cached_scalar_query_bound", "PostgreSQL Mapper cached scalar bound"
	}
	queryLogger.InfoContext(ctx, message, "operation", operation, "source_generation", state.client.identity.Generation, "method_slot", state.slot)
	return &CachedQuery[T]{state: binding}, nil
}

// Run 业务作用：在原普通来源责任内合并缓存未命中，同源事务中始终使用原事务视图并绕过共享缓存。
// 参数说明：
// - ctx：原总预算，cachehit仍取得原普通连接；来源关闭、事务模式及实际参数门禁先于缓存。
// - args：按冻结Parameters提供的实际值，Valuer及指针先同步解除，SQL与摘要只使用同一份规范快照；无绑定声明仍必须为空。
// 返回：完整独立集合切片；默认严格传播缓存或codec失败，显式绕过只运行尚未开始的原一次SQL或交付已完整值，命中不增加数据库尝试。
func (q *CachedQuery[T]) Run(ctx context.Context, args []any) ([]T, error) {
	return q.run(ctx, args, false, false)
}

// run 业务作用：共用同快照参数及原来源缓存入口，按冻结结果形状保留集合或首行的缺失与保护语义。
// 参数说明：
// - ctx：原调用预算和SQL作用域。
// - args：按固定参数合同提供的实际值。
// - first：是否只映射原SQL首行。
// - required：是否必须存在首行，缓存空结果同样产生业务未命中。
// 返回：完整有界集合或最多一项首行结果；required缺失在原控制域内处理，不能由外层包装补加失败。
func (q *CachedQuery[T]) run(ctx context.Context, args []any, first, required bool) ([]T, error) {
	if q == nil || q.state == nil || ctx == nil {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	state := q.state
	var field string
	arguments := func(ctx context.Context, values []any) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := resolveArguments(values); err != nil {
			return err
		}
		bound, err := state.bindings.Bind(values)
		if err != nil {
			return err
		}
		canonical, err := bound.Values()
		if err != nil {
			return err
		}
		// 规范SQL值与身份来自同一私有参数组，回调后不能再从另一份可变业务输入构造摘要。
		copy(values, canonical)
		if state.suffix == nil {
			field, err = bound.HashKey(state.query.state.sql)
		} else {
			// 后缀只读取本次实际SQL使用的原参数组，不能从另一组宿主值或同名新声明重建身份。
			field, err = state.suffix.HashKey(state.query.state.sql, bound)
		}
		if err != nil {
			state.recordCacheEvent(core.MapperCacheEventHashKeyError)
			return err
		}
		return ctx.Err()
	}
	cache := func(ctx context.Context, scope *core.MapperCallScope, category *int, load func() ([]T, error)) ([]T, error) {
		values, err := state.runPooled(ctx, scope, category, field, load)
		if err == nil && required && len(values) == 0 {
			*category = 7
			return nil, queryFailure{
				stage: "not_found",
				cause: ErrNotFound,
			}
		}
		return values, err
	}
	return state.query.run(ctx, args, cache, arguments, first, required)
}

// runPooled 业务作用：在已经接纳的原Source借用中读取、解码或回源，不让缓存命中绕过来源关闭和真实排干。
// 参数说明：
// - ctx：原普通连接context，缓存和codec沿用该预算，不另建后台loader。
// - scope：本次原逻辑路径，只有真正进入SQL才转为database。
// - category：为缓存、codec及结果容量保留原固定阶段。
// - field：同一次规范SQL参数快照生成的完整字段，不接受独立业务缓存参数。
// - load：原连接上的完整查询、资源关闭及数据库观察。
// 返回：命中结果或真实回源结果，历史格式在完整解码后按当前codec回写；任何失败无部分交付，不自动重试。
func (s *cachedQueryState[T]) runPooled(ctx context.Context, scope *core.MapperCallScope, category *int, field string, load func() ([]T, error)) ([]T, error) {
	*category = 0
	if err := scope.SetPath(core.MapperCallCache); err != nil {
		return nil, err
	}
	var loaded []T
	loadedOK := false
	var missing error
	result, report, err := s.cache.GetOrLoadOptionalWithReport(ctx, s.namespace, field, s.ttl, func(original context.Context) ([]byte, bool, error) {
		var err error
		loaded, err = load()
		if err != nil {
			if *category == 7 {
				// 原SQL资源已关闭且确认必需首行缺失，只报告本次absence，不把它当缓存故障或写入空值。
				missing = err
				return nil, false, nil
			}
			return nil, false, err
		}
		loadedOK = true
		*category = 3
		encoded, err := s.codec.Encode(original, loaded)
		return encoded, true, err
	})
	if err != nil {
		s.recordCacheEvent(core.MapperCacheEventLoadError)
		switch report.Stage {
		case core.MapperCacheStageRead:
			s.recordCacheEvent(core.MapperCacheEventGetError)
		case core.MapperCacheStageWrite:
			s.recordCacheEvent(core.MapperCacheEventPutError)
		case core.MapperCacheStageLoader:
			if loadedOK {
				s.recordCacheEvent(core.MapperCacheEventEncodeError)
			}
		}
		if loadedOK && report.LoaderCompleted && (report.Stage == core.MapperCacheStageLoader || report.Stage == core.MapperCacheStageWrite) {
			reason := "encode"
			if report.Stage == core.MapperCacheStageWrite {
				reason = "write"
			}
			// 已完整执行的SQL只能交付本次原值；编码或写回失败不能取得第二次SQL执行资格。
			if s.bypassCache(ctx, reason) {
				*category = 0
				return loaded, nil
			}
		} else if !report.LoaderStarted && report.Stage == core.MapperCacheStageRead && s.bypassCache(ctx, "read") {
			// 原缓存SDK已实际退出，后续SQL仍由原Source借用持有；不重新进入缓存或派生后台加载。
			return load()
		}
		if missing != nil {
			// 缺失后原预算失效仍是取消，不能借已有缺失分类把实际后续失败变成正常业务未命中。
			*category = 0
		}
		return nil, queryFailure{
			stage: "cache_load",
			cause: err,
		}
	}
	if result.State == core.MapperCacheAbsent {
		s.recordCacheEvent(core.MapperCacheEventMiss)
		s.recordCacheEvent(core.MapperCacheEventLoad)
		s.recoverCache(ctx)
		return nil, missing
	}
	if result.State == core.MapperCacheLoaded {
		s.recordCacheEvent(core.MapperCacheEventMiss)
		s.recordCacheEvent(core.MapperCacheEventLoad)
		s.recordCacheEvent(core.MapperCacheEventPut)
		s.recoverCache(ctx)
		return loaded, nil
	}
	if result.State == core.MapperCacheHitAfterWait {
		s.recordCacheEvent(core.MapperCacheEventHitAfterWait)
	} else {
		s.recordCacheEvent(core.MapperCacheEventHit)
	}
	*category = 3
	values, rewrite, err := s.codec.Decode(ctx, result.Bytes)
	if err != nil {
		s.recordCacheEvent(core.MapperCacheEventDecodeError)
		if s.bypassCache(ctx, "decode") {
			return load()
		}
		return nil, queryFailure{
			stage: "cache_decode",
			cause: err,
		}
	}
	if len(values) > s.maximum {
		s.recordCacheEvent(core.MapperCacheEventDecodeError)
		*category = 4
		return nil, queryFailure{
			stage: "cache_rows",
			cause: ErrRowCapacity,
		}
	}
	if rewrite {
		// 仅完整受检结果可迁移；普通Put没有代际栅栏，不能保证与并发业务清理或回填的全局顺序。
		encoded, err := s.codec.Encode(ctx, values)
		if err != nil {
			s.recordCacheEvent(core.MapperCacheEventEncodeError)
		} else {
			err = s.cache.Put(ctx, s.namespace, field, encoded, s.ttl)
			if err != nil {
				s.recordCacheEvent(core.MapperCacheEventPutError)
			} else {
				s.recordCacheEvent(core.MapperCacheEventPut)
			}
		}
		if err != nil {
			if s.bypassCache(ctx, "rewrite") {
				*category = 0
				return append(make([]T, 0, len(values)), values...), nil
			}
			return nil, queryFailure{
				stage: "cache_rewrite",
				cause: err,
			}
		}
	}
	s.recoverCache(ctx)
	// 不把宿主复用的外层切片直接交给业务，元素对象图仍遵守原codec的业务所有权合同。
	return append(make([]T, 0, len(values)), values...), nil
}

// String 业务作用：默认诊断不展开SQL、缓存域或codec。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q CachedQuery[T]) String() string {
	return "namapper_pgsql.CachedQuery"
}

// GoString 业务作用：详细格式化同样保持查询及缓存声明私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q CachedQuery[T]) GoString() string {
	return q.String()
}

// LogValue 业务作用：结构化日志不遍历缓存域、原Source或宿主codec。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q CachedQuery[T]) LogValue() slog.Value {
	return slog.StringValue(q.String())
}
