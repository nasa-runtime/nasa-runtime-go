package namappersqlite

import "context"

type DynamicStreamQueryConfig[T any] DynamicQueryConfig[T]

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
