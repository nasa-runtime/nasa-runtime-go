package namappersqlite

import (
	"context"

	sqlite "nasa/natx-sqlite"
)

type ScalarStreamQueryConfig[T any] ScalarQueryConfig[T]

// NewScalarStreamQuery 业务作用：冻结严格单列的静态stream方法，空结果及首行之前同样核对原生结果形状。
// 参数说明：
// - ctx：独立准备预算，不携带受管SQL域。
// - client：固定原SQLite来源及Operation为stream的方法目录。
// - config：原模板、完整只读预算与必填显式SQLValue转换，NULL仍是实际单元格而非缺失行。
// 返回：可同步Run或纯准备两类拥有型流的原StreamQuery；列数不符为ErrScalarColumn且不step、不调用转换器，不创建事务或隐式类型转换。
func NewScalarStreamQuery[T any](ctx context.Context, client *Client, config ScalarStreamQueryConfig[T]) (*StreamQuery[T], error) {
	query, err := newScalarQuery(ctx, client, ScalarQueryConfig[T](config), queryPolicy{
		stream: true,
	})
	if err != nil {
		return nil, err
	}
	return &StreamQuery[T]{state: query.state}, nil
}

// prepareStaticStatement 业务作用：冻结原静态SQL及同组参数，只有单列stream声明要求原生执行前精确列数。
// 参数说明：
// - args：已经按原结构顺序固定的显式SQLite绑定。
// 返回：纯内存语句或原构造错误；旧普通查询、单列缓冲与写返回继续沿原语句合同，不扩大缓存或动态声明。
func (s *queryState[T]) prepareStaticStatement(args []sqlite.SQLValue) (*sqlite.Statement, error) {
	if s.policy.stream && s.policy.columns != 0 {
		return sqlite.NewStatementWithResultColumns(s.sql, args, s.options, s.policy.columns)
	}
	return sqlite.NewStatement(s.sql, args, s.options)
}
