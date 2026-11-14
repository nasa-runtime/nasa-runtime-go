package namappersqlite

import (
	"context"

	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

type ReturningScalarQueryConfig[T any] struct {
	Method          string
	Nodes           []core.SQLNode
	Options         sqlite.StatementOptions
	MaxAffectedRows uint64
	MaxTotalChanges uint64
	Decode          func(context.Context, sqlite.SQLValue) (T, error)
}

// NewReturningScalarQuery 业务作用：在原同源事务内交付本条DML的严格单列返回值，转换失败保留原事务回滚保护。
// 参数说明：
// - ctx：独立准备context，不接受受管SQL域。
// - client：固定原SQLite来源与静态方法目录。
// - config：query与mandatory身份、明确DML/Write=true、完整预算、双影响量正上限及必填显式值转换。
// 返回：复用Run、One、Optional和ForEach的原Query；完整元数据包括零行也须恰好一列，不推断历史主键或创建事务。
func NewReturningScalarQuery[T any](ctx context.Context, client *Client, config ReturningScalarQueryConfig[T]) (*Query[T], error) {
	return newScalarQuery(ctx, client, ScalarQueryConfig[T]{
		Method:  config.Method,
		Nodes:   config.Nodes,
		Options: config.Options,
		Decode:  config.Decode,
	}, queryPolicy{
		write:    true,
		affected: config.MaxAffectedRows,
		total:    config.MaxTotalChanges,
	})
}
