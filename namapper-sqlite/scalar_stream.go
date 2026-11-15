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
// 返回：纯内存语句或原构造错误；普通查询、单列缓冲与写返回继续沿原语句合同，不取得缓存权限。
func (s *queryState[T]) prepareStaticStatement(args []sqlite.SQLValue) (*sqlite.Statement, error) {
	return s.prepareResultStatement(s.sql, args)
}

// prepareResultStatement 业务作用：冻结同次最终SQL及绑定并按stream单列声明固定原生形状，不把基线模板误作动态执行结果。
// 参数说明：
// - text：原静态SQL或同次受信Build已完整渲染的SQL。
// - args：与最终节点同序的显式绑定，不能按基线占位符数量重解释。
// 返回：原不可变语句及预算；只有stream单列声明要求精确列数，旧缓冲和写返回合同保持不变。
func (s *queryState[T]) prepareResultStatement(text string, args []sqlite.SQLValue) (*sqlite.Statement, error) {
	if s.policy.stream && s.policy.columns != 0 {
		return sqlite.NewStatementWithResultColumns(text, args, s.options, s.policy.columns)
	}
	return sqlite.NewStatement(text, args, s.options)
}
