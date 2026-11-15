package namappersqlite

import (
	"context"

	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

type DynamicStreamQueryConfig[T any] DynamicQueryConfig[T]

type DynamicScalarStreamQueryConfig[T any] struct {
	Method       string
	Nodes        []core.SQLNode
	Options      sqlite.StatementOptions
	MaxArguments int
	Build        func(context.Context, []sqlite.SQLValue) ([]core.SQLNode, []sqlite.SQLValue, error)
	Decode       func(context.Context, sqlite.SQLValue) (T, error)
}

// NewDynamicStreamQuery 业务作用：把受信运行期SQL构造接入原stream目录及独立流观察，构造完成后才开始真实游标窗口。
// 参数说明：
// - ctx：独立准备预算，不携带SQL执行域。
// - client：原SQLite来源与Operation为stream的静态方法目录。
// - config：精确基线模板、只读总预算、原业务输入上限及必填同步Build/Decode，最终节点与同组绑定共同受检。
// 返回：只支持同步Run的原StreamQuery，沿auto/mandatory/never资格；动态声明拒绝两类Owned准备，不把Build放到后台或脱离原Source责任。
func NewDynamicStreamQuery[T any](ctx context.Context, client *Client, config DynamicStreamQueryConfig[T]) (*StreamQuery[T], error) {
	query, err := newDynamicQuery(ctx, client, DynamicQueryConfig[T](config), queryPolicy{
		stream: true,
	})
	if err != nil {
		return nil, err
	}
	return &StreamQuery[T]{state: query.state}, nil
}

// NewDynamicScalarStreamQuery 业务作用：在原Source内构造受信动态只读SQL，并在首次step前核对最终结果为严格一列。
// 参数说明：
// - ctx：独立准备预算，不携带SQL执行域。
// - client：原SQLite来源与stream方法目录。
// - config：精确基线、原输入上限、只读预算、同步Build及显式SQLValue转换；列合同作用于最终SQL而非基线。
// 返回：同步StreamQuery，NULL与空结果分开；无转换或构造者拒绝，动态Owned仍不提供，实际错列不step或调用转换器且保留原事务失败。
func NewDynamicScalarStreamQuery[T any](ctx context.Context, client *Client, config DynamicScalarStreamQueryConfig[T]) (*StreamQuery[T], error) {
	if config.Decode == nil {
		observePreparation(false)
		return nil, ErrInvalid
	}
	query, err := newDynamicQuery(ctx, client, DynamicQueryConfig[T]{
		Method:       config.Method,
		Nodes:        config.Nodes,
		Options:      config.Options,
		MaxArguments: config.MaxArguments,
		Build:        config.Build,
		Decode:       scalarRowDecoder(config.Decode),
	}, queryPolicy{
		stream:  true,
		columns: 1,
	})
	if err != nil {
		return nil, err
	}
	return &StreamQuery[T]{state: query.state}, nil
}
