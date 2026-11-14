package namappersqlite

import (
	"context"
	"log/slog"

	sqlite "nasa/natx-sqlite"
)

// CachedScalarQuery 以原SQL单列标量声明映射首值，使用明确的零或一项集合codec区分不存在与值为零或nil。
type CachedScalarQuery[T any] struct {
	query CachedQuery[T]
}

// NewCachedScalarQuery 业务作用：绑定保留单列约束的标量缓存入口，保持必需与可选未命中、原事务保护及真实资源退出语义。
// 参数说明：
// - ctx：独立启动预算，不允许SQL作用域。
// - query：原NewScalarQuery创建的auto或never单列标量查询，首行映射不读取后续行到宿主解码器。
// - config：同CachedQueryConfig，codec必须明确编码零或一项集合；结果形状使用独立字段前缀和封套，不能互换业务codec。
// 返回：One与Optional入口；实际SQL要求恰好一列，不验证行唯一性，缺失的One冷回源不写缓存，Optional缺失同样不写负缓存。
func NewCachedScalarQuery[T any](ctx context.Context, query *Query[T], config CachedQueryConfig[T]) (*CachedScalarQuery[T], error) {
	cached, err := newCachedQuery(ctx, query, config, cacheScalar)
	if err != nil {
		return nil, err
	}
	return &CachedScalarQuery[T]{query: *cached}, nil
}

// One 业务作用：从原缓存或原SQL首个标量交付必需标量值，缺失被忽略时也不能保留原事务提交资格。
// 参数说明：
// - ctx：原预算与SQL作用域，ambient同源事务不使用共享缓存。
// - args：按冻结Parameters提供的实际SQL值，命中同样完成原声明校验。
// 返回：首行完整值；缺失返回零值及ErrNotFound，失败不交付部分结果，不验证唯一性。
func (q *CachedScalarQuery[T]) One(ctx context.Context, args []sqlite.SQLValue) (T, error) {
	var zero T
	if q == nil {
		observePreparation(false)
		return zero, ErrInvalid
	}
	values, err := q.query.run(ctx, args, queryDelivery[T]{
		first:    true,
		required: true,
	})
	if err != nil {
		return zero, err
	}
	return values[0], nil
}

// Optional 业务作用：交付可选标量与独立存在事实，正常缺失不污染连接或使原事务只能回滚。
// 参数说明：
// - ctx：原预算及作用域，关闭和真实排干要求与集合缓存相同。
// - args：原声明要求的稳定实际SQL参数。
// 返回：存在时值和true；缺失时零值、false和nil，值本身为零或nil不改变存在事实。
func (q *CachedScalarQuery[T]) Optional(ctx context.Context, args []sqlite.SQLValue) (T, bool, error) {
	var zero T
	if q == nil {
		observePreparation(false)
		return zero, false, ErrInvalid
	}
	values, err := q.query.run(ctx, args, queryDelivery[T]{first: true})
	if err != nil || len(values) == 0 {
		return zero, false, err
	}
	return values[0], true, nil
}

// String 业务作用：默认诊断不展开SQL、参数或标量缓存域。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q CachedScalarQuery[T]) String() string {
	return "namappersqlite.CachedScalarQuery"
}

// GoString 业务作用：详细格式化同样保持单列声明与codec私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q CachedScalarQuery[T]) GoString() string {
	return q.String()
}

// LogValue 业务作用：结构化日志不遍历原来源、缓存及宿主映射器。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q CachedScalarQuery[T]) LogValue() slog.Value {
	return slog.StringValue(q.String())
}
