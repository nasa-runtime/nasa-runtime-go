# namapper-sqlite

为显式准备的 SQLite 数据源提供强类型只读查询。导入 `nasa/namapper-sqlite`，包名 `namappersqlite`。client 固定原数据源实例和静态方法目录；SQL、完整结果物化、业务映射和同步日志都在原受管执行域内完成。映射失败先撤销原借用资格，环境事务即使吞掉错误也不能提交先前写入。

## 来源与执行架构

应用先通过 [natx-sqlite](../natx-sqlite/README.md) 创建 owner 和 DataSource，再用 [namapper-core](../namapper-core/README.md) 建立静态 MapperMethodCatalog。`NewClient` 按值固定来源句柄与目录，核对每个方法的 driver 和 datasource；`NewQuery` 固定具体方法、结构 SQL、预算和同步解码器。构造 context 必须独立于任何受管 SQL 域。组件不创建池、不安装全局名称、不接管 owner，也不按同名新来源重绑旧 client。

每次执行进入原 DataSource.WithExecution：先确定方法的事务资格，再在原连接上执行受检只读 statement；原生 statement 已经真实 finalize、结果完整复制到 Go 后，才逐行调用 Decode。原 Source 调用、借用或嵌套事务责任持续覆盖映射、defer 和终态日志；等待超时不能证明宿主回调已经退出，也不提前归还其容量或文件权威。

| 方法 TxMode | 执行行为 |
| --- | --- |
| auto | 无环境事务时借用原池；有原同源环境事务时加入原连接，不隐式 BEGIN |
| mandatory | 只加入活跃的原同源环境事务；缺失时拒绝 |
| never | 仅允许独立调用；存在环境事务时拒绝 |

普通借用、另一个来源、同名新 owner、旧封闭 context 和其它后端的 SQL 域不能取得本方法的事务资格。资格、执行或解码失败保留原域失败，不通过独立连接继续；成功查询不提交外层事务。

## 显式查询

以下函数接受应用已准备的 DataSource，查询表结构为 `records(id INTEGER PRIMARY KEY)`。SQL 节点仅包含受信静态文本及显式绑定，业务值不拼接到 SQL 中。

```go
package app

import (
    "context"
    "errors"

    core "nasa/namapper-core"
    mapper "nasa/namapper-sqlite"
    sqlite "nasa/natx-sqlite"
)

func LoadIDs(ctx context.Context, source *sqlite.DataSource, minimum int64) ([]int64, error) {
    prefix, err := core.SQLText("SELECT id FROM records WHERE id >= ")
    if err != nil {
        return nil, err
    }
    suffix, err := core.SQLText(" ORDER BY id")
    if err != nil {
        return nil, err
    }
    nodes := []core.SQLNode{
        prefix,
        core.SQLBind(),
        suffix,
    }
    text, _, err := core.RenderSQLite(nodes)
    if err != nil {
        return nil, err
    }
    catalog, err := core.NewMapperMethodCatalog([]core.MapperMethodConfig{
        {
            Method: "Records.IDs",
            Mapper: "Records",
            Driver: "sqlite",
            Datasource: "local",
            Operation: "query",
            TxMode: "auto",
            SQLTemplate: text,
        },
    })
    if err != nil {
        return nil, err
    }
    client, err := mapper.NewClient(context.Background(), mapper.ClientConfig{
        Source: source,
        Catalog: catalog,
    })
    if err != nil {
        return nil, err
    }
    query, err := mapper.NewQuery(context.Background(), client, mapper.QueryConfig[int64]{
        Method: "Records.IDs",
        Nodes: nodes,
        Options: sqlite.DefaultStatementOptions(),
        Decode: func(ctx context.Context, row mapper.Row) (int64, error) {
            value, err := row.Value(0)
            if err != nil {
                return 0, err
            }
            if value.Kind != sqlite.Integer {
                return 0, errors.New("records.id must be INTEGER")
            }
            return value.Integer, ctx.Err()
        },
    })
    if err != nil {
        return nil, err
    }
    return query.Run(ctx, []sqlite.SQLValue{
        {
            Kind: sqlite.Integer,
            Integer: minimum,
        },
    })
}
```

通常在独立启动阶段构造 client/query，业务阶段复用并调用 Run、One 或 Optional。目录中的 datasource 必须等于来源实际名称，方法必须声明 `Driver: "sqlite"`、`Operation: "query"` 与明确的 TxMode；节点经 RenderSQLite 生成的 SQL 必须与目录 SQLTemplate 完全一致。构造只冻结声明，不 prepare SQL，因此语法和表结构错误在实际执行时返回。

| 查询入口 | 结果与未命中 |
| --- | --- |
| Run | 完整 `[]T`；空结果合法，失败不返回部分集合 |
| One | 只映射首行；空结果为 ErrNotFound，并使原活跃域失败 |
| Optional | 只映射首行，返回 `(T, bool, error)`；空结果为零值、false、nil |

One 和 Optional 不验证唯一性，也不向 SQL 自动添加 LIMIT。底层仍完整消费全部原生结果并执行全部行数与字节预算检查；只需要首行时应在受信模板中明确 LIMIT。

## 参数、行令牌与预算

SQL 使用 RenderSQLite 支持的基础 SQLNode，绑定值只接受有序 SQLValue：NULL、整数、有限实数、UTF8 文本及 BLOB。参数数量必须等于渲染后的绑定数；没有宿主 Scanner、隐式字符串转换或任意 SQL 拼接。参数对象图在调用期间必须稳定。参数验证在受管回调内完成，非法参数可能已经取得借用，但不会执行 SQL。

Row 仅在本次 Decode 返回之前有效。Columns 交付独立列名切片，Value 按零基位置读取带类型值，每次 BLOB 读取重新复制，空 BLOB 与 NULL 分开表达。Decode 至少读取一个 Value；只访问列名或返回常量不能作为有效行映射。越界或取消首错不能被解码器吞掉后交付成功；返回后旧 Row 的 Columns 和 Value 固定拒绝，也不能影响下一行。解码器应显式核对 Kind，业务类型和字段组合由应用定义。

Options 必须为完整合法的 StatementOptions，建议从 DefaultStatementOptions 开始设置；Write 必须为 false，实际只读性还由原生 authorizer 和 statement readonly 检查。INSERT RETURNING 等写入不能借查询入口获得执行权。

Timeout 从每次方法调用开始固定，取请求、来源和方法期限的更早值，覆盖取池、SQL、映射及同步收尾，不按行续期。MaxRows、MaxBytes 等原生限制针对完整 SQL 结果；任意业务类型 T、Decode 闭包及其自行分配的对象内存由应用负责，这些原生预算不构成业务对象大小上限。Decode 必须同步完成并响应 context，组件不会启动后台解码任务制造已退出的假象。

## 失败、日志与能力边界

执行失败以 QueryError 表达固定摘要与 FailureStage，不默认展开 SQL、参数、路径或宿主错误。业务可显式通过 errors.Is/As 识别 ErrQueryFailed、ErrNotFound、原来源错误、取消或解码原因；原错误链可能包含敏感材料，框架日志不遍历宿主 Error、Is 或 Unwrap。panic 和 Goexit 沿原调用栈退出，先封闭行令牌、保留失败，再由原执行域完成真实收尾。查询不自动重试。

组件借用 `nalog.For("namapper-sqlite")`，不初始化或关闭全局日志。来源/查询绑定与后续恢复为 INFO，普通成功和取消为 DEBUG，参数、未命中及期限为有界 WARN，执行、映射和异常为有界 ERROR；来源门禁和最终交付失败由原 natx-sqlite 执行域记录，Mapper 不在其责任归还后追加日志。固定门禁保留抑制数，不按请求参数建立日志状态。日志只使用原来源数字身份、静态方法槽、固定阶段及行数，不记录 SQL 或解码材料。

当前提供静态只读集合及首行查询，不提供写命令、流消费、缓存、动态 trim/foreach、Mapper 宏、独立 Mapper 指标或自动应用装配。原 DataSource 的事务、存储压力、维护、备份和关闭合同仍由 natx-sqlite 管理；Identity 只是历史来源身份，不恢复关闭后的权限。
