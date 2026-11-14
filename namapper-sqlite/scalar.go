package namappersqlite

import (
	"context"
	"errors"

	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

var ErrScalarColumn = errors.New("namapper-sqlite: scalar column count rejected")

type ScalarQueryConfig[T any] struct {
	Method  string
	Nodes   []core.SQLNode
	Options sqlite.StatementOptions
	Decode  func(context.Context, sqlite.SQLValue) (T, error)
}

// NewScalarQuery 业务作用：冻结严格单列只读查询与显式SQLite值转换，保留NULL和空结果的不同业务事实。
// 参数说明：
// - ctx：独立启动context，不允许受管SQL域。
// - client：固定原SQLite来源与静态方法目录。
// - config：精确方法、同模板节点、完整只读预算和必填同步值转换，不执行隐式Scanner或数值转换。
// 返回：复用Run、One、Optional和ForEach的原受管Query；实际列数在完整结果元数据处检查，零行多列同样拒绝。
func NewScalarQuery[T any](ctx context.Context, client *Client, config ScalarQueryConfig[T]) (*Query[T], error) {
	if config.Decode == nil {
		observePreparation(false)
		return nil, ErrInvalid
	}
	decode := config.Decode
	return newQuery(ctx, client, QueryConfig[T]{
		Method:  config.Method,
		Nodes:   config.Nodes,
		Options: config.Options,
		Decode: func(ctx context.Context, row Row) (T, error) {
			value, err := row.Value(0)
			if err != nil {
				var zero T
				return zero, err
			}
			// Value已经复制BLOB并记录行访问，业务只接收显式值，不取得行令牌或原生控制权。
			return decode(ctx, value)
		},
	}, queryPolicy{
		columns: 1,
	})
}
