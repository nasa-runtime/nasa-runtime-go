package namappersqlite

import (
	"context"
	"log/slog"

	core "nasa/namapper-core"
)

// BoundCachedScalarQuery固定受检参数单列首值形状，独立成员名称阻止与普通首行包装直接转换。
type BoundCachedScalarQuery[T any] struct {
	scalar BoundCachedQuery[T]
}

// NewBoundCachedScalarQuery 业务作用：绑定原NewScalarQuery的严格单列合同及受检参数缓存，空结果同样须通过列数门禁。
// 参数说明：
// - ctx：原独立构造预算，不允许SQL域。
// - query：原NewScalarQuery创建的auto或never静态只读Query，只映射首值且不验证唯一性。
// - config：原缓存、零或一项集合codec、目录与政策；参数另允许不可空JSON及可空时间戳、日历与钟面类型。
// 返回：固定scalar字段与封套的原声明入口；普通行、动态、专用stream或写声明拒绝，缺失不写负缓存。
func NewBoundCachedScalarQuery[T any](ctx context.Context, query *Query[T], config CachedQueryConfig[T]) (*BoundCachedScalarQuery[T], error) {
	cached, err := prepareCachedQuery(ctx, query, config, cacheScalar, true)
	if err != nil {
		return nil, err
	}
	return &BoundCachedScalarQuery[T]{scalar: BoundCachedQuery[T]{state: cached.state}}, nil
}

// PrepareArguments 业务作用：按原标量入口声明冻结SQL值与字段身份，不能把其它形状的等内容快照当作原计划。
// 参数说明：
// - args：原声明顺序的基础值、明确Core JSON值或标准time.Time，沿完整累计预算。
// 返回：本入口不可变计划；任何声明、类型或容量失败整体拒绝，不执行SQL或Host转换。
func (q *BoundCachedScalarQuery[T]) PrepareArguments(args []any) (*core.CacheSQLArguments, error) {
	if q == nil {
		return nil, ErrInvalid
	}
	return q.scalar.PrepareArguments(args)
}

// One 业务作用：在原Source、参数来源及实际单列门禁内取得必需首值，不以缓存命中或空结果替代列数验证。
// 参数说明：
// - ctx：原请求与固定总预算，同源事务中旁路共享缓存。
// - arguments：本入口原完整参数计划，缺席或其它声明拒绝。
// 返回：完整首值；缺失ErrNotFound，失败零值且原域保留拒绝，不验证行唯一性。
func (q *BoundCachedScalarQuery[T]) One(ctx context.Context, arguments *core.CacheSQLArguments) (T, error) {
	var zero T
	if q == nil {
		return zero, ErrInvalid
	}
	values, err := q.scalar.run(ctx, arguments, queryDelivery[T]{
		first:    true,
		required: true,
	})
	if err != nil {
		return zero, err
	}
	return values[0], nil
}

// Optional 业务作用：交付可选单列首值与独立存在事实，SQL NULL或Go零值不能被视为没有结果行。
// 参数说明：
// - ctx：原预算与作用域，实际映射、codec和日志仍须退出。
// - arguments：本标量入口的原完整计划，不能用于恢复已关闭Source。
// 返回：存在时值及true，缺失零值/false/nil，失败无部分结果，不缓存缺失事实。
func (q *BoundCachedScalarQuery[T]) Optional(ctx context.Context, arguments *core.CacheSQLArguments) (T, bool, error) {
	var zero T
	if q == nil {
		return zero, false, ErrInvalid
	}
	values, err := q.scalar.run(ctx, arguments, queryDelivery[T]{first: true})
	if err != nil || len(values) == 0 {
		return zero, false, err
	}
	return values[0], true, nil
}

// String 业务作用：默认展示不输出标量缓存目录、SQL或参数材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q BoundCachedScalarQuery[T]) String() string {
	return "namappersqlite.BoundCachedScalarQuery"
}

// GoString 业务作用：详细格式化同样保持标量声明私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q BoundCachedScalarQuery[T]) GoString() string {
	return q.String()
}

// LogValue 业务作用：结构日志不自动读取参数计划或业务首值。
// 参数说明: 无。
// 返回：固定摘要值。
func (q BoundCachedScalarQuery[T]) LogValue() slog.Value {
	return slog.StringValue(q.String())
}
