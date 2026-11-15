package namappersqlite

import (
	"context"
	"log/slog"

	core "nasa/namapper-core"
)

// BoundCachedQuery固定原只读集合缓存及规范参数声明，参数快照不持有连接或执行权限。
type BoundCachedQuery[T any] struct {
	state *cachedQueryState[T]
}

// NewBoundCachedQuery 业务作用：为显式规范参数、JSON值和日期时间身份建立独立集合缓存入口，使SQL文本与摘要共用原规范值。
// 参数说明：
// - ctx：原独立启动预算，不允许SQL域。
// - query：原auto或never静态只读集合查询。
// - config：原cache、codec、目录与政策，Parameters另允许不可空CacheSQLJSON及可空时间戳、日历与钟面类型。
// 返回：固定原声明的缓存入口；不执行SQL或访问缓存后端，不改变旧NewCachedQuery支持的参数类型。
func NewBoundCachedQuery[T any](ctx context.Context, query *Query[T], config CachedQueryConfig[T]) (*BoundCachedQuery[T], error) {
	cached, err := prepareCachedQuery(ctx, query, config, cacheCollection, true)
	if err != nil {
		return nil, err
	}
	return &BoundCachedQuery[T]{state: cached.state}, nil
}

// PrepareArguments 业务作用：纯内存按本入口的原声明一次冻结实际SQL规范值及缓存身份，Host转换不在此执行。
// 参数说明：
// - args：声明顺序的基础值，JSON只接受原Core.CacheSQLJSONValue，日期时间只接受标准time.Time；继续遵守完整数量、类型及累计预算。
// 返回：可复用的不可变参数快照；未知类型、Valuer、缺席、可空性或预算失败整体拒绝，不访问Source或缓存。
func (q *BoundCachedQuery[T]) PrepareArguments(args []any) (*core.CacheSQLArguments, error) {
	if q == nil || q.state == nil {
		return nil, ErrInvalid
	}
	return q.state.bindings.Bind(args)
}

// Run 业务作用：在原Source资格内复验同一声明快照，用其共同导出的实际SQL值及字段访问原缓存或执行一次查询。
// 参数说明：
// - ctx：本次Run的固定总预算，含取池、参数复验、SQL、缓存、codec及实际收尾。
// - arguments：本入口PrepareArguments的原完整快照；另一声明即使内容相同也拒绝。
// 返回：完整业务集合；nil或外来快照失败保留原域拒绝，事务中仍旁路共享缓存，不授予新来源或写权限。
func (q *BoundCachedQuery[T]) Run(ctx context.Context, arguments *core.CacheSQLArguments) ([]T, error) {
	return q.run(ctx, arguments, queryDelivery[T]{})
}

// run 业务作用：让受检参数集合、首行及标量共用原Source与同一参数快照门禁，不能因结果包装改变身份或失败资格。
// 参数说明：
// - ctx：原请求及本次Run总预算。
// - arguments：原声明的完整规范参数计划，nil仍在Source内保留拒绝。
// - delivery：包内固定集合、必需或可选首行合同，不由codec或参数计划决定。
// 返回：完整集合或最多一项首行；任何失败无部分结果，实际资源及Host责任沿原执行路径等待。
func (q *BoundCachedQuery[T]) run(ctx context.Context, arguments *core.CacheSQLArguments, delivery queryDelivery[T]) ([]T, error) {
	if q == nil || q.state == nil {
		return nil, ErrInvalid
	}
	state := q.state
	var frozen core.CacheSQLArguments
	if arguments != nil {
		frozen = *arguments
	}
	// 先固定参数句柄，宿主context换头不能替换计划；nil仍进入原Source，再在其真实责任内保留声明拒绝。
	return state.query.runCached(ctx, nil, delivery, state, &frozen)
}

// String 业务作用：默认展示不展开原来源、参数声明或JSON业务材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q BoundCachedQuery[T]) String() string {
	return "namappersqlite.BoundCachedQuery"
}

// GoString 业务作用：详细格式化同样保持受检缓存声明私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q BoundCachedQuery[T]) GoString() string {
	return q.String()
}

// LogValue 业务作用：结构日志不读取参数计划或缓存正文。
// 参数说明: 无。
// 返回：固定摘要值。
func (q BoundCachedQuery[T]) LogValue() slog.Value {
	return slog.StringValue(q.String())
}
