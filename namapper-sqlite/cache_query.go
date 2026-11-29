package namappersqlite

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"nasa/nalog"
	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

var ErrCacheEntry = errors.New("namapper-sqlite: invalid cached result")
var ErrCacheGenerationChanged = errors.New("namapper-sqlite: cache generation changed")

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

// CachedQuery只缓存原只读集合，事务中使用原事务视图，不访问共享缓存。
type CachedQuery[T any] struct {
	state *cachedQueryState[T]
}

type cachedQueryState[T any] struct {
	query      Query[T]
	cache      core.SingleFlightMapperL2Cache
	codec      core.CacheCodec[[]T]
	bindings   core.CacheSQLBindings
	parameters []core.CacheSQLParameter
	suffix     *core.CacheSQLSuffix
	generation sqlite.CacheGenerationReader
	namespace  string
	ttl        *uint64
	errors     core.MapperCacheErrorPolicy
	shape      cacheQueryShape
	degraded   nalog.EventGate
}

// NewCachedQuery 业务作用：冻结原SQLite集合查询、缓存、codec、业务域和精确参数合同，防止命中切换来源或绕过事务。
// 参数说明：
// - ctx：独立启动预算，不允许任何受管SQL域。
// - query：原auto或never静态只读集合，不能是动态、标量或写返回声明。
// - config：显式缓存或应用默认 L2、有效集合codec、HasCachedQuery目录项、完整sqlite来源业务域、可选TTL/后缀、固定Int64/Float64/Text/Bytes可空参数和错误政策。
// 返回：不执行SQL或缓存的不可变声明；随机owner身份不可用时仍可构造并永久旁路共享缓存，不转授owner关闭权。
func NewCachedQuery[T any](ctx context.Context, query *Query[T], config CachedQueryConfig[T]) (*CachedQuery[T], error) {
	return newCachedQuery(ctx, query, config, cacheCollection)
}

// newCachedQuery 业务作用：按固定集合、首行或单列首值合同冻结原缓存声明，结果形状不能由请求或宿主codec替换。
// 参数说明：
// - ctx：独立启动预算。
// - query：原auto或never静态只读声明，标量形状须由原NewScalarQuery建立，动态SQL不能使用基线缓存身份。
// - config：完整原来源缓存、codec、业务域、参数、TTL及错误政策。
// - shape：包内固定结果形状，用于字段与封套隔离，首行仍保留完整Native容量。
// 返回：完整不可变声明或固定拒绝，不访问后端、不转授原Source或事务权限。
func newCachedQuery[T any](ctx context.Context, query *Query[T], config CachedQueryConfig[T], shape cacheQueryShape) (*CachedQuery[T], error) {
	return prepareCachedQuery(ctx, query, config, shape, false)
}

// prepareCachedQuery 业务作用：固定原来源、结果形状及参数入口，使受检快照可显式增加JSON类型而不改变原SQLValue入口合同。
// 参数说明：
// - ctx：原独立启动预算，不能借环境SQL域构造。
// - query：原静态只读查询，仍拒绝动态、写返回及mandatory缓存声明。
// - config：显式缓存或应用默认 L2、codec、业务域、参数、TTL及错误政策。
// - shape：原固定集合、首行或标量结果形状。
// - checkedArguments：仅快照入口允许JSON及明确日期时间声明，其余类型与原入口一致。
// 返回：原不可变缓存声明或固定拒绝，不执行SQL或访问缓存后端，不转授Source权限。
func prepareCachedQuery[T any](ctx context.Context, query *Query[T], config CachedQueryConfig[T], shape cacheQueryShape, checkedArguments bool) (*CachedQuery[T], error) {
	if ctx == nil || query == nil || query.state == nil || config.Codec == nil || config.Catalog == nil {
		observePreparation(false)
		return nil, ErrInvalid
	}
	cache, err := core.ResolveMapperL2Cache(config.Cache)
	if err != nil {
		observePreparation(false)
		return nil, err
	}
	frozen, codec, catalog := *query, *config.Codec, *config.Catalog
	state := frozen.state
	prefix := "sqlite:" + state.client.identity.Name + ":"
	columns := 0
	if shape == cacheScalar {
		columns = 1
	}
	if shape > cacheScalar || state.dynamic != nil || state.requirement == sqlite.TransactionRequired || state.policy.write || state.policy.stream || state.policy.columns != columns || len(config.Parameters) != state.binds || !strings.HasPrefix(config.Namespace, prefix) || len(config.Namespace) <= len(prefix) || config.CacheErrors != core.MapperCacheErrorsStrict && config.CacheErrors != core.MapperCacheErrorsBypass {
		observePreparation(false)
		return nil, ErrInvalid
	}
	parameters := append([]core.CacheSQLParameter(nil), config.Parameters...)
	for _, parameter := range parameters {
		if !cachedParameterSupported(parameter.Kind, checkedArguments) {
			observePreparation(false)
			return nil, ErrInvalid
		}
	}
	bindings, err := core.NewCacheSQLBindings(parameters)
	if err != nil {
		observePreparation(false)
		return nil, err
	}
	var suffix *core.CacheSQLSuffix
	if config.HashKeySuffix != nil {
		suffix, err = core.NewCacheSQLSuffix(bindings, *config.HashKeySuffix)
		if err != nil {
			observePreparation(false)
			return nil, err
		}
	}
	if err := codec.Validate(); err != nil {
		observePreparation(false)
		return nil, err
	}
	metadata, err := catalog.Metadata()
	if err != nil {
		observePreparation(false)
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
		observePreparation(false)
		return nil, ErrInvalid
	}
	if _, err := core.CacheHashKey(state.sql, nil); err != nil {
		observePreparation(false)
		return nil, err
	}
	reader, err := state.client.source.CacheGenerationReader()
	if err != nil {
		observePreparation(false)
		return nil, err
	}
	ownerNamespace, identityErr := state.client.source.CacheNamespace()
	binding := &cachedQueryState[T]{
		query:      frozen,
		cache:      cache,
		codec:      codec,
		bindings:   *bindings,
		parameters: parameters,
		suffix:     suffix,
		generation: *reader,
		errors:     config.CacheErrors,
		shape:      shape,
	}
	if identityErr == nil {
		binding.namespace = ownerNamespace + ":" + strings.Clone(config.Namespace)
	}
	if config.TTLMillis != nil {
		ttl := *config.TTLMillis
		binding.ttl = &ttl
	}
	// 原来源、owner隔离名与完整合同均已固定，宿主context不能将声明改绑至同名新来源。
	if _, err := state.client.source.CheckTransactionScope(ctx, sqlite.TransactionForbidden); err != nil {
		observePreparation(false)
		return nil, err
	}
	observePreparation(true)
	mapperLogger.Info("SQLite Mapper cached query bound", "operation", "cached_query_bound", "source_id", state.client.identity.OwnerID, "method_slot", state.slot, "shape", shape)
	return &CachedQuery[T]{state: binding}, nil
}

// Run 业务作用：在原Source同步责任内读取有界缓存或运行原一次查询，事务、来源和实际只读门禁不能由命中替代。
// 参数说明：
// - ctx：原总预算，覆盖取池、只读资格、后端、SQL、映射、codec及实际收尾。
// - args：按固定Parameters提供的稳定显式SQLValue，SQL与摘要使用同一规范快照，空Blob与NULL不同。
// 返回：完整独立外层集合；默认严格缓存错误，显式绕过仍不重放已执行SQL，不提供跨来源或外部writer的一致性保证。
func (q *CachedQuery[T]) Run(ctx context.Context, args []sqlite.SQLValue) ([]T, error) {
	return q.run(ctx, args, queryDelivery[T]{})
}

// run 业务作用：让集合与首行包装共用原Source同步缓存入口，必需首行缺失在原执行域内处理。
// 参数说明：
// - ctx：原请求预算及传播资格。
// - args：原显式SQLite参数组。
// - delivery：包内固定集合或必需/可选首行交付，不由codec决定。
// 返回：完整业务集合或最多一项首行；缺失不写首行缓存，错误不返回部分值。
func (q *CachedQuery[T]) run(ctx context.Context, args []sqlite.SQLValue, delivery queryDelivery[T]) ([]T, error) {
	if q == nil || q.state == nil {
		observePreparation(false)
		return nil, ErrInvalid
	}
	state := q.state
	return state.query.runCached(ctx, args, delivery, state, nil)
}

// arguments 业务作用：先核对完整SQLite值合同，再从同一基础参数组固定实际绑定与缓存摘要，避免丢弃不属于Kind的材料。
// 参数说明：
// - args：原稳定有序SQLValue，只有显式标签对应字段可携带值。
// 返回：同一规范参数组的独立SQLite值及字段；非法、数量、可空性或累计缓存预算不成立时不访问后端或执行SQL。
func (s *cachedQueryState[T]) arguments(args []sqlite.SQLValue) ([]sqlite.SQLValue, string, error) {
	if _, err := sqlite.NewStatement(s.query.state.sql, args, s.query.state.options); err != nil {
		return nil, "", err
	}
	values := make([]any, len(args))
	for index, value := range args {
		switch value.Kind {
		case sqlite.Null:
		case sqlite.Integer:
			values[index] = value.Integer
		case sqlite.Real:
			values[index] = value.Real
		case sqlite.Text:
			values[index] = value.Text
		case sqlite.Blob:
			// Native的nil Blob仍为空Blob；Core的nil字节默认NULL，必须在生成同源身份前显式区分。
			values[index] = append([]byte{}, value.Blob...)
		}
	}
	bound, err := s.bindings.Bind(values)
	if err != nil {
		return nil, "", err
	}
	return s.argumentPlan(bound)
}

// argumentPlan 业务作用：在原声明门禁后从同一规范快照取得SQL值及缓存字段，不按Text猜测JSON或日期时间身份。
// 参数说明：
// - bound：原bindings.Bind产生的完整参数组，外部等内容声明不能替代。
// 返回：独立SQLite参数与对应字段；来源、类型或字段失败不交付半组，不执行SQL或访问缓存。
func (s *cachedQueryState[T]) argumentPlan(bound *core.CacheSQLArguments) ([]sqlite.SQLValue, string, error) {
	// 同一内容不足以证明同一声明，必须先拒绝外来或缺席的快照，再读取任何实际SQL值。
	if err := s.bindings.ValidateArguments(bound); err != nil {
		return nil, "", err
	}
	canonical, err := bound.Values()
	if err != nil {
		return nil, "", err
	}
	if len(canonical) != len(s.parameters) {
		return nil, "", core.ErrCacheSQLBindingType
	}
	parameters := make([]sqlite.SQLValue, len(canonical))
	for index, value := range canonical {
		if value == nil {
			continue
		}
		switch typed := value.(type) {
		case int64:
			parameters[index] = sqlite.SQLValue{
				Kind:    sqlite.Integer,
				Integer: typed,
			}
		case float64:
			parameters[index] = sqlite.SQLValue{
				Kind: sqlite.Real,
				Real: typed,
			}
		case string:
			parameters[index] = sqlite.SQLValue{
				Kind: sqlite.Text,
				Text: typed,
			}
		case []byte:
			parameters[index] = sqlite.SQLValue{
				Kind: sqlite.Blob,
				Blob: typed,
			}
		case time.Time:
			// 瞬间和日历日期都由Core交付time.Time，必须按原冻结声明区分，不能从零时或时区反推业务类型。
			switch s.parameters[index].Kind {
			case core.CacheSQLTimestampMicros:
				parameters[index], err = TimestampMicrosSQLValue(typed)
			case core.CacheSQLCalendarDate:
				parameters[index], err = CalendarDateSQLValue(typed)
			default:
				return nil, "", core.ErrCacheSQLBindingType
			}
			if err != nil {
				return nil, "", err
			}
		default:
			// 声明不授予SQLite未支持的绑定类型，不能把其它规范产物静默替换为SQL NULL。
			return nil, "", core.ErrCacheSQLBindingType
		}
	}
	var field string
	if s.suffix == nil {
		field, err = bound.HashKey(s.query.state.sql)
	} else {
		field, err = s.suffix.HashKey(s.query.state.sql, bound)
	}
	if err != nil {
		s.recordCacheEvent(core.MapperCacheEventHashKeyError)
	}
	if s.shape == cacheFirst {
		field = "first:" + field
	} else if s.shape == cacheScalar {
		field = "scalar:" + field
	}
	return parameters, field, err
}

// cachedParameterSupported 业务作用：把只有规范参数快照能表达的JSON和时间语义限制在显式受检入口，不扩大旧SQLValue缓存合同。
// 参数说明：
// - kind：原位置声明的基础类型，不从运行期值猜测。
// - checkedArguments：是否只接受原声明PrepareArguments快照。
// 返回：旧Int64、Float64、Text和Bytes始终可用；JSON、时间戳、日历与钟面仅受检入口可用，其它类型拒绝。
func cachedParameterSupported(kind core.CacheSQLParameterKind, checkedArguments bool) bool {
	switch kind {
	case core.CacheSQLInt64, core.CacheSQLFloat64, core.CacheSQLText, core.CacheSQLBytes:
		return true
	case core.CacheSQLJSON, core.CacheSQLTimestampMicros, core.CacheSQLCalendarDate, core.CacheSQLClockTimeMicros:
		return checkedArguments
	default:
		return false
	}
}

// String 业务作用：默认诊断保护原来源、业务缓存域、SQL和codec。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q CachedQuery[T]) String() string {
	return "namappersqlite.CachedQuery"
}

// GoString 业务作用：详细格式化同样不展开缓存声明或闭包。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q CachedQuery[T]) GoString() string {
	return q.String()
}

// LogValue 业务作用：结构化日志不自动展开来源、SQL或业务材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q CachedQuery[T]) LogValue() slog.Value {
	return slog.StringValue(q.String())
}
