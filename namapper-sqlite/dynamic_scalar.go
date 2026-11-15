package namappersqlite

import (
	"context"

	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

type DynamicScalarQueryConfig[T any] struct {
	Method       string
	Nodes        []core.SQLNode
	Options      sqlite.StatementOptions
	MaxArguments int
	Build        func(context.Context, []sqlite.SQLValue) ([]core.SQLNode, []sqlite.SQLValue, error)
	Decode       func(context.Context, sqlite.SQLValue) (T, error)
}

// NewDynamicScalarQuery 业务作用：在原Source责任内完成受信动态只读构造，并把完整单列结果交给显式SQLValue转换。
// 参数说明：
// - ctx：独立准备预算，不携带SQL执行域。
// - client：原SQLite来源与query方法目录。
// - config：精确基线、输入上限、完整只读预算及同步构造和转换函数。
// 返回：复用Run、One、Optional、ForEach及Stream的Query；缓冲在完整结果元数据处核对一列，NULL与缺行分开，不取得动态缓存或写权限。
func NewDynamicScalarQuery[T any](ctx context.Context, client *Client, config DynamicScalarQueryConfig[T]) (*Query[T], error) {
	return newDynamicScalarQuery(ctx, client, config, queryPolicy{})
}

// newDynamicScalarQuery 业务作用：共同冻结动态query与stream的显式单列转换，保持同次最终节点、绑定与原执行域。
// 参数说明：
// - ctx：独立准备预算，执行时仍按原Source重新核对资格。
// - client：固定原SQLite来源与静态目录。
// - config：基线模板、原输入上限及不得脱离调用方责任的Build和Decode。
// - policy：普通query或stream形态，列数在此固定为一，不授予写入或缓存权限。
// 返回：不可变原查询状态；缺少转换或构造函数时拒绝，不执行SQL或调用宿主函数。
func newDynamicScalarQuery[T any](ctx context.Context, client *Client, config DynamicScalarQueryConfig[T], policy queryPolicy) (*Query[T], error) {
	if config.Decode == nil {
		observePreparation(false)
		return nil, ErrInvalid
	}
	policy.columns = 1
	return newDynamicQuery(ctx, client, DynamicQueryConfig[T]{
		Method:       config.Method,
		Nodes:        config.Nodes,
		Options:      config.Options,
		MaxArguments: config.MaxArguments,
		Build:        config.Build,
		Decode:       scalarRowDecoder(config.Decode),
	}, policy)
}
