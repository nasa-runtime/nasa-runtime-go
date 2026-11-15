package namappersqlite

import (
	"context"
	"log/slog"

	core "nasa/namapper-core"
)

// BoundCachedFirstQuery固定受检参数首行形状，成员名称与标量包装不同，不能通过Go类型转换互换合同。
type BoundCachedFirstQuery[T any] struct {
	first BoundCachedQuery[T]
}

// NewBoundCachedFirstQuery 业务作用：为原只读查询绑定受检参数首行缓存，保留完整Native结果预算和必需/可选存在事实。
// 参数说明：
// - ctx：原独立构造预算，不允许SQL域。
// - query：原auto或never静态普通行查询，只映射首行且不验证唯一性。
// - config：原缓存、零或一项集合codec、目录与政策；参数另允许不可空JSON及可空时间戳、日历与钟面类型。
// 返回：固定first字段与封套的原声明入口；动态、专用stream、标量或写声明拒绝，缺失不写负缓存。
func NewBoundCachedFirstQuery[T any](ctx context.Context, query *Query[T], config CachedQueryConfig[T]) (*BoundCachedFirstQuery[T], error) {
	cached, err := prepareCachedQuery(ctx, query, config, cacheFirst, true)
	if err != nil {
		return nil, err
	}
	return &BoundCachedFirstQuery[T]{first: BoundCachedQuery[T]{state: cached.state}}, nil
}

// PrepareArguments 业务作用：按本首行入口的原声明纯冻结实际SQL值及共享字段身份，不从其它形状借用参数来源。
// 参数说明：
// - args：原声明顺序的基础值、明确Core JSON值或标准time.Time，不调用Host转换。
// 返回：本入口完整不可变计划；数量、类型、来源声明或预算失败无部分产物，不执行SQL或缓存。
func (q *BoundCachedFirstQuery[T]) PrepareArguments(args []any) (*core.CacheSQLArguments, error) {
	if q == nil {
		return nil, ErrInvalid
	}
	return q.first.PrepareArguments(args)
}

// One 业务作用：在原Source资格与同一参数计划内取得必需首行，缺失不能被吞掉后恢复原事务提交。
// 参数说明：
// - ctx：原请求与总预算，事务中仍使用原视图并旁路共享缓存。
// - arguments：本入口PrepareArguments生成的原计划，等内容其它形状同样拒绝。
// 返回：完整首行；缺失ErrNotFound，失败零值且无部分结果，不验证行唯一性。
func (q *BoundCachedFirstQuery[T]) One(ctx context.Context, arguments *core.CacheSQLArguments) (T, error) {
	var zero T
	if q == nil {
		return zero, ErrInvalid
	}
	values, err := q.first.run(ctx, arguments, queryDelivery[T]{
		first:    true,
		required: true,
	})
	if err != nil {
		return zero, err
	}
	return values[0], nil
}

// Optional 业务作用：区分正常首行缺失与业务零值，保持原Source、完整结果及受检参数门禁。
// 参数说明：
// - ctx：原请求与作用域，等待实际Host、codec和日志退出。
// - arguments：本入口的完整原计划，不证明来源仍可执行。
// 返回：存在时完整值及true，缺失零值/false/nil，失败无部分结果且不写缺失缓存。
func (q *BoundCachedFirstQuery[T]) Optional(ctx context.Context, arguments *core.CacheSQLArguments) (T, bool, error) {
	var zero T
	if q == nil {
		return zero, false, ErrInvalid
	}
	values, err := q.first.run(ctx, arguments, queryDelivery[T]{first: true})
	if err != nil || len(values) == 0 {
		return zero, false, err
	}
	return values[0], true, nil
}

// String 业务作用：默认展示不输出首行缓存目录、SQL或参数材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q BoundCachedFirstQuery[T]) String() string {
	return "namappersqlite.BoundCachedFirstQuery"
}

// GoString 业务作用：详细格式化同样保持首行声明私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q BoundCachedFirstQuery[T]) GoString() string {
	return q.String()
}

// LogValue 业务作用：结构日志不自动读取参数计划或缓存结果。
// 参数说明: 无。
// 返回：固定摘要值。
func (q BoundCachedFirstQuery[T]) LogValue() slog.Value {
	return slog.StringValue(q.String())
}
