package namappersqlite

import (
	"context"
	"strings"
	"time"

	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

type DynamicQueryConfig[T any] struct {
	Method       string
	Nodes        []core.SQLNode
	Options      sqlite.StatementOptions
	MaxArguments int
	Build        func(context.Context, []sqlite.SQLValue) ([]core.SQLNode, []sqlite.SQLValue, error)
	Decode       func(context.Context, Row) (T, error)
}

type dynamicQueryPlan struct {
	maximum int
	build   func(context.Context, []sqlite.SQLValue) ([]core.SQLNode, []sqlite.SQLValue, error)
}

// NewDynamicQuery 业务作用：把受信运行期结构SQL构造固定到原方法与只读来源，构造、执行及映射共用真实Source责任。
// 参数说明：
// - ctx：独立启动context，不允许受管SQL域。
// - client：原SQLite来源与静态方法目录。
// - config：基线Nodes须精确匹配原SQLTemplate，Options只读，MaxArguments为0至32766；Build接收私有业务SQLValue组并交付最终受检Nodes及同序实际绑定，Decode必填。
// 返回：复用Run/One/Optional/ForEach/Stream的Query；构造不调用Build或SQL，动态查询不取得缓存、写入、裸连接或模板解析权限。
func NewDynamicQuery[T any](ctx context.Context, client *Client, config DynamicQueryConfig[T]) (*Query[T], error) {
	return newDynamicQuery(ctx, client, config, queryPolicy{})
}

// newDynamicQuery 业务作用：冻结受信动态构造与只读方法形态，使普通query和独立stream观察共用原Source及渲染门禁。
// 参数说明：
// - ctx：独立准备预算，不携带SQL执行域。
// - client：原来源与静态目录。
// - config：基线模板、输入上限及必须同步结束的构造和映射函数。
// - policy：普通只读或stream方法形态，不授予动态写入或缓存权限。
// 返回：尚未执行的原查询状态；纯准备不调用Build，实际构造继续由原Source内的prepareDynamic承担。
func newDynamicQuery[T any](ctx context.Context, client *Client, config DynamicQueryConfig[T], policy queryPolicy) (*Query[T], error) {
	if config.Build == nil || config.MaxArguments < 0 || config.MaxArguments > sqlite.MaxStatementBindings {
		observePreparation(false)
		return nil, ErrInvalid
	}
	plan := &dynamicQueryPlan{
		maximum: config.MaxArguments,
		build:   config.Build,
	}
	query, err := newQuery(ctx, client, QueryConfig[T]{
		Method:  config.Method,
		Nodes:   config.Nodes,
		Options: config.Options,
		Decode:  config.Decode,
	}, policy)
	if err != nil {
		return nil, err
	}
	query.state.dynamic = plan
	return query, nil
}

// prepareDynamic 业务作用：先冻结完整有效业务输入，再在原预算内运行受信构造，最终SQL与绑定同时受检后才开放原生执行。
// 参数说明：
// - ctx：原Source内的标准取消与固定总期限，构造及全部defer不得脱离该责任。
// - args：原稳定业务SQLValue组，数量已按MaxArguments受检，不能经宿主隐式转换。
// - stage：本次固定阶段，宿主构造失败与框架参数/渲染拒绝分别保留。
// 返回：完整独立只读计划；无效输入不调用Build，构造或渲染失败不prepare SQL，不交付部分计划或重试。
func (s *queryState[T]) prepareDynamic(ctx context.Context, args []sqlite.SQLValue, stage *FailureStage) (*sqlite.Statement, error) {
	// 沿Native的完整输入类型和累计字节政策核对后才复制业务材料，不能在丢弃Kind外字段后把非法输入变合法。
	if _, err := sqlite.NewStatement(s.sql, args, s.options); err != nil {
		return nil, err
	}
	frozen := make([]sqlite.SQLValue, len(args))
	for index, value := range args {
		frozen[index] = value
		if value.Kind == sqlite.Blob {
			frozen[index].Blob = append([]byte{}, value.Blob...)
		} else if value.Kind == sqlite.Text {
			frozen[index].Text = strings.Clone(value.Text)
		}
	}
	if err := queryContextFailure(ctx); err != nil {
		return nil, err
	}
	*stage = StagePlanning
	nodes, values, err := s.dynamic.build(ctx, frozen)
	if err != nil {
		// 仅本包与渲染器明确的输入/容量拒绝归参数门禁，不遍历宿主错误推断其阶段或级别。
		switch err {
		case ErrArgumentCount, ErrInvalid, core.ErrSQLInvalid, core.ErrSQLCapacity, core.ErrSQLScope, core.ErrSQLUnsupported, core.ErrSQLTextBinding, core.ErrSQLTrimInvalid, core.ErrSQLTrimCapacity, core.ErrSQLTrimUnsupported:
			*stage = StageArguments
		}
		return nil, err
	}
	if err := queryContextFailure(ctx); err != nil {
		return nil, err
	}
	*stage = StageArguments
	text, binds, err := core.RenderSQLite(nodes)
	if err != nil {
		return nil, err
	}
	// 最终结构与实际绑定必须来自同一次构造，不能按基线占位符数量解释条件或列表展开后的SQL。
	if len(values) != binds {
		return nil, ErrArgumentCount
	}
	return sqlite.NewStatement(text, values, s.options)
}

// queryContextFailure 业务作用：按原固定期限裁决业务阶段取消，避免Source监督与标准子context同时结束时把已到期责任降为普通取消。
// 参数说明：
// - ctx：仅由原Source派生的私有标准context，不接受构造者替换预算。
// 返回：固定期限已过时为DeadlineExceeded，否则保留标准context的取消状态；不解除真实业务回调或defer责任。
func queryContextFailure(ctx context.Context) error {
	if deadline, exists := ctx.Deadline(); exists && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return ctx.Err()
}
