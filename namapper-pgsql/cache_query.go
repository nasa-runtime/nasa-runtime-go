package namapper_pgsql

import (
	"context"
	"log/slog"
	"strings"

	core "nasa/namapper-core"
	"nasa/natx"
)

type CachedQueryConfig[T any] struct {
	Cache     *core.SingleFlightMapperL2Cache
	Codec     *core.CacheCodec[[]T]
	Catalog   *core.MapperCacheCatalog
	Namespace string
	TTLMillis *uint64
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
	field     string
	ttl       *uint64
}

// NewCachedQuery 业务作用：把无绑定参数的auto或never集合查询与原缓存、类型codec及完整授权域冻结为独立声明。
// 参数说明：
// - ctx：独立启动context，不允许SQL作用域，冻结声明后才读取宿主预算。
// - query：原固定PostgreSQL来源的集合查询，必须没有prepared绑定且模式为auto或never。
// - config：原owner、有效集合codec、HasCachedQuery为true的固定目录项、以postgresql:原Source名称:开头的完整业务命名空间及可选毫秒TTL。
// 返回：只缓存集合Run的独立句柄；不执行SQL或缓存，不提供参数化、单行、标量或流缓存，关闭owner仍在实际调用时拒绝。
func NewCachedQuery[T any](ctx context.Context, query *Query[T], config CachedQueryConfig[T]) (*CachedQuery[T], error) {
	if ctx == nil || query == nil || query.state == nil || config.Cache == nil || config.Codec == nil || config.Catalog == nil {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	frozenQuery, cache, codec, catalog := *query, *config.Cache, *config.Codec, *config.Catalog
	state := frozenQuery.state
	if state.binds != 0 || state.scalar || state.mode != "auto" && state.mode != "never" || !strings.HasPrefix(config.Namespace, "postgresql:"+state.client.identity.Name+":") {
		observePreparation(ctx, false)
		return nil, ErrInvalid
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
	field, err := core.CacheHashKey(state.sql, nil)
	if err != nil {
		observePreparation(ctx, false)
		return nil, err
	}
	binding := &cachedQueryState[T]{
		query:     frozenQuery,
		cache:     cache,
		codec:     codec,
		namespace: strings.Clone(config.Namespace),
		field:     field,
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
	queryLogger.InfoContext(ctx, "PostgreSQL Mapper cached collection bound", "operation", "cached_query_bound", "source_generation", state.client.identity.Generation, "method_slot", state.slot)
	return &CachedQuery[T]{state: binding}, nil
}

// Run 业务作用：在原普通来源责任内合并缓存未命中，同源事务中始终使用原事务视图并绕过共享缓存。
// 参数说明：
// - ctx：原总预算，cachehit仍取得原普通连接；来源关闭、事务模式及实际参数门禁先于缓存。
// - args：当前无绑定声明必须为空，不能另行提供与SQL无关的缓存身份。
// 返回：完整独立集合切片；缓存或codec失败传播且不自动回源，命中不增加数据库尝试，回源才计真实SQL。
func (q *CachedQuery[T]) Run(ctx context.Context, args []any) ([]T, error) {
	if q == nil || q.state == nil || ctx == nil {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	state := q.state
	return state.query.run(ctx, args, state.runPooled)
}

// runPooled 业务作用：在已经接纳的原Source借用中读取、解码或回源，不让缓存命中绕过来源关闭和真实排干。
// 参数说明：
// - ctx：原普通连接context，缓存和codec沿用该预算，不另建后台loader。
// - scope：本次原逻辑路径，只有真正进入SQL才转为database。
// - category：为缓存、codec及结果容量保留原固定阶段。
// - load：原连接上的完整查询、资源关闭及数据库观察。
// 返回：命中结果或真实回源结果，历史格式在完整解码后按当前codec回写；任何失败无部分交付，不自动重试。
func (s *cachedQueryState[T]) runPooled(ctx context.Context, scope *core.MapperCallScope, category *int, load func() ([]T, error)) ([]T, error) {
	*category = 0
	if err := scope.SetPath(core.MapperCallCache); err != nil {
		return nil, err
	}
	var loaded []T
	result, err := s.cache.GetOrLoad(ctx, s.namespace, s.field, s.ttl, func(original context.Context) ([]byte, error) {
		var err error
		loaded, err = load()
		if err != nil {
			return nil, err
		}
		*category = 3
		return s.codec.Encode(original, loaded)
	})
	if err != nil {
		return nil, queryFailure{
			stage: "cache_load",
			cause: err,
		}
	}
	if result.State == core.MapperCacheLoaded {
		return loaded, nil
	}
	*category = 3
	values, rewrite, err := s.codec.Decode(ctx, result.Bytes)
	if err != nil {
		return nil, queryFailure{
			stage: "cache_decode",
			cause: err,
		}
	}
	if len(values) > s.query.state.maximum {
		*category = 4
		return nil, queryFailure{
			stage: "cache_rows",
			cause: ErrRowCapacity,
		}
	}
	if rewrite {
		// 仅完整受检结果可迁移；普通Put没有代际栅栏，不能保证与并发业务清理或回填的全局顺序。
		encoded, err := s.codec.Encode(ctx, values)
		if err == nil {
			err = s.cache.Put(ctx, s.namespace, s.field, encoded, s.ttl)
		}
		if err != nil {
			return nil, queryFailure{
				stage: "cache_rewrite",
				cause: err,
			}
		}
	}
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
