package namapper_pgsql

import (
	"context"
	"errors"

	core "nasa/namapper-core"
)

var ErrScalarColumns = errors.New("namapper-pgsql: scalar query requires exactly one result column")

type ScalarQueryConfig struct {
	Method string
	Nodes  []core.SQLNode
}

// NewScalarQuery 业务作用：冻结单列PostgreSQL标量映射及事务模式，复用原来源、实际扫描和关闭责任。
// 参数说明：
// - ctx：不携带SQL作用域的独立启动context。
// - client：已经绑定实际PostgreSQL来源及静态方法目录的client。
// - config：精确query方法及结构化静态节点，列类型由T与database/sql映射合同决定。
// 返回：只接受单列结果的强类型Query；One读取必需首值，Optional允许无行，Run至多收集一行。构造不执行SQL。
func NewScalarQuery[T any](ctx context.Context, client *Client, config ScalarQueryConfig) (*Query[T], error) {
	return newQuery(ctx, client, QueryConfig[T]{
		Method:  config.Method,
		Nodes:   config.Nodes,
		MaxRows: 1,
		Decode:  decodeScalar[T],
	}, true, "query")
}

// decodeScalar 业务作用：通过受控Row把唯一列映射为实际Go值，使NULL及宿主Scanner仍受同一行门禁约束。
// 参数说明：
// - row：只有一次Scan资格的当前行，列数已经由执行器确认。
// 返回：完整标量值；NULL类型不兼容、间接目标或转换失败返回零值及原原因，不自动做JSON或字段反射映射。
func decodeScalar[T any](row Row) (T, error) {
	var value T
	if err := row.Scan(&value); err != nil {
		var zero T
		return zero, err
	}
	return value, nil
}
