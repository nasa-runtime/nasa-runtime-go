# namapper

使用应用托管SQL来源时，可通过[napp原SQLSource准备绑定](../napp/README.md#同一原sqlsource准备mysql-mapper)
在原组件Prepare中取得同来源、目录、阈值和通知队列的客户端。绑定保留原来源关闭责任，客户端不取得池或队列关闭权。

固定命名来源的 MySQL 强类型结果集、同步逐行查询与 INSERT、UPDATE、DELETE 命令。静态 SQL 通过结构化节点渲染，值使用真实 prepared 参数；
查询按冻结事务模式加入原 Source 事务或借用固定原池，跨来源或同名新代际在 SQL 前拒绝。结果按明确行数和列数上限
收集，解码、实际扫描、Rows/Stmt 关闭及终态诊断完成前保留事务责任。慢执行日志默认WARN且不带SQL，
可按原静态方法独立冷却；流查询按排除消费者的Active时长判断。
可显式启用固定参数合同的集合、首行或标量缓存和写命令提交后清理；缓存命中仍持有原来源借用，事务内读取直接使用原事务视图。
client默认保留固定方法的缓存事件计数，CacheEvents交付独立只读快照，不把缓存事件当作数据库尝试。

导入 `nasa/namapper`，配合 `nasa/natx` 与 `nasa/namapper-core`。本组件不创建或关闭连接池、不安装
默认数据源、不生成 Mapper 代码，也不拥有后台查询任务。

## 固定来源与静态声明

宿主先配置实际 MySQL 连接器、连接数量和驱动 I/O 超时，准备命名 natx.Source 及冻结方法目录，
再在独立启动 context 内调用 NewClient。当前支持 github.com/go-sql-driver/mysql 的实际驱动描述；
驱动描述用于选择适配实现，连接器、代理、远端服务与数据库权限的信任仍由宿主负责。

Client 保留原 Source 与目录的值副本。原对象被重新赋值不会改绑到默认池或同名新来源，Source 的
关闭状态仍由共享的原代际控制。Client 不接管来源寿命；没有独立 Close，宿主通过 Source 撤权与排干，
最后关闭原池。

NewQuery 接收 QueryConfig，冻结方法、节点渲染结果、绑定数、MaxRows 和解码器引用。选定方法须
同时满足以下声明：

| 字段 | 合同 |
| --- | --- |
| Driver | mysql |
| Datasource | 与原 Source.Identity().Name 精确相同，不按别名或大小写猜测 |
| Operation | query |
| TxMode | mandatory、auto 或 never，构造后不能按请求改写 |
| SQLTemplate | 与 RenderMySQL 的最终 SQL 完全相同 |
| MaxRows | 集合入口 Run 的上限，1 至 MaxQueryRows，即 65536 |
| Decode | 必填同步函数，接收 Row 并返回一个业务值 |

SQL 节点遵守 namapper-core 的引用、参数与展开预算。构造不准备远端语句或验证列存在；声明冻结
不会把 SQL 变成授权凭证。SQL 必须受信，不能改变事务控制、autocommit、数据库来源或执行隐式提交
语句；本组件不审核 SQL 的只读属性、完整语法或数据库权限。

当前查询入口只支持静态 SQL，其它操作类别或模板不匹配返回 ErrMethodMismatch，不自动改变执行方式。
动态 SQL 可在构造前由宿主明确选择节点，但冻结后的查询
不会按每次请求重新渲染。

## 事务模式与连接选择

| TxMode | 执行边界 |
| --- | --- |
| mandatory | 必须携带原 Source 的活跃事务；缺少事务直接拒绝，不新建事务或取普通池 |
| auto | 原同源事务中复用原连接；确实没有 SQL 作用域时才借用原 Source 的普通池，不隐式 BEGIN |
| never | 取池前要求独立 context；任何本包事务、独占会话或普通借用标记均拒绝 |

这些规则适用于 Run、One、Optional 和 NewScalarQuery。auto 的跨来源、同名新代际、默认事务、
过期事务、独占会话及手工普通借用不能退化为池外查询。never 的事务拒绝先于普通取消预检，已经
取消的子 context 也会使原事务保留 rollback-only；其它模式在原同源事务中的入口取消同样保留失败。
资格检查计入原逻辑方法寿命，执行前拒绝不增加数据库尝试。

普通池路径需要宿主显式开启 SourceConfig.MaxConnections，默认0停用：

```go
orders, err := natx.NewSource(startupCtx, natx.SourceConfig{
    Name:            "orders",
    DB:              configuredPool,
    MaxTransactions: 32,
    MaxConnections:  8,
})
if err != nil {
    return err
}
```

MaxConnections 限制独立取池、查询、实际 Rows/Stmt、连接收尾及日志责任，不与事务名额混用。
容量满或停用时不回退默认池；已经在同源事务内的 auto 查询不消耗普通连接名额。来源、连接器和
配置仍由宿主拥有，普通借用的完整边界见 [natx 普通池连接](../natx/CONNECTION.md)。

普通查询成功后健康连接返池，执行、参数、映射或关闭失败保守退役。没有事务包围的语句可能已经
自动提交，消费失败、取消或后续退役不能撤销其副作用；query 声明不证明 SQL 只读，也不提供写命令
影响量门禁。SQL 不得遗留事务、会话锁、角色或其它会影响下一位借用者的状态。写命令仍仅支持
mandatory，不能把 auto/never 当作有回滚保证的批量写入入口。

## 强类型映射

以下代码中的 orders 是宿主已经准备的命名 Source，startupCtx 不携带 SQL 作用域：

```go
type Account struct {
    ID     uint64
    Amount int64
}

text, err := namapper_core.SQLText("SELECT id,amount FROM account WHERE id = ")
if err != nil {
    return err
}
nodes := []namapper_core.SQLNode{
    text,
    namapper_core.SQLBind(),
}
preparedSQL, _, err := namapper_core.RenderMySQL(nodes)
if err != nil {
    return err
}
catalog, err := namapper_core.NewMapperMethodCatalog([]namapper_core.MapperMethodConfig{
    {
        Method:      "accounts.Reader.Find",
        Mapper:      "accounts.Reader",
        Driver:      "mysql",
        Datasource:  "orders",
        Operation:   "query",
        TxMode:      "mandatory",
        SQLTemplate: preparedSQL,
    },
})
if err != nil {
    return err
}
client, err := namapper.NewClient(startupCtx, namapper.ClientConfig{
    Source:  orders,
    Catalog: catalog,
})
if err != nil {
    return err
}
query, err := namapper.NewQuery(startupCtx, client, namapper.QueryConfig[Account]{
    Method:  "accounts.Reader.Find",
    Nodes:   nodes,
    MaxRows: 1,
    Decode: func(row namapper.Row) (Account, error) {
        var account Account
        err := row.Scan(&account.ID, &account.Amount)
        return account, err
    },
})
if err != nil {
    return err
}

var accounts []Account
err = orders.Run(ctx, func(txCtx context.Context) error {
    var err error
    accounts, err = query.Run(txCtx, []any{id})
    return err
})
if err != nil {
    return err
}
// 此处外层事务已经确认提交，再按业务规则交付accounts。
```

参数按占位符顺序传入，只复制外层列表；参数对象图及宿主 driver.Valuer 的稳定性由调用方负责。
宿主 Valuer 在实际 Prepare 后、驱动取得执行借用锁之前同步求值一次，回调和 defer 真正结束后才
执行 SQL；原 panic 或 Goexit 沿当前作用域退出，原事务仍能回滚。查询与命令使用同一规则。
参数间接指针最多 32 层，值接收者的空指针按 SQL NULL 处理；不支持命名参数。Valuer 返回值遵守
驱动值类型并允许完整 uint64，不递归执行其返回值中的另一个 Valuer。ErrArgumentValue 表示值或
间接层不成立，回调的原失败通过 errors.Is/As 保留。
不匹配的参数数在同源嵌套作用域中拒绝，不准备 SQL。行数上限是交付容量，不给 SQL 自动追加 LIMIT；
业务应把查询本身的代价、稳定排序和权限纳入自己的 SQL 合同。

## 行作用域与容量

每个实际结果集最多 MaxQueryColumns，即 1024 列，超过时在 Next 和 Decode 前拒绝。每行映射器
必须成功调用一次 Row.Scan；重复、并发、未扫描及结束后的访问分别拒绝。Row 只提供 Scan，
不交付 Next、Close 或原始 Rows。映射失败不返回部分集合，空结果返回有效空切片。

基本目标由 database/sql 映射；宿主 sql.Scanner 的列先复制为独立值，再在标准库扫描返回后依次
调用。宿主 Scanner 的 panic 或 Goexit 不会把标准库扫描的关闭锁留给后续 Rows.Close。基本目标
可能在宿主 Scanner 前被赋值，失败时目标可能已经部分改变，解码器须按错误处理结果。
sql.RawBytes 在任意指针层都拒绝，避免借用字节跨下一行失效。基本目标允许最多 32 层指针，
包括用 `**int64` 接收 SQL NULL；但间接目标中隐藏的 sql.Scanner 以 ErrRowScanTarget 拒绝，避免
标准库递归转换时重新进入宿主代码。自定义 Scanner 应直接传入其实际接收者；需要组合空值处理时
也可以使用直接的 sql.Null[T] 目标。目标检查不执行宿主方法，拒绝同样保留到行结束。

映射器返回后先封闭本行准入，再等待已经进入的 Scan 及 Scanner 的 defer 实际结束，之后才推进
下一行。取消不代表任意宿主 Scanner 已退出，也不会另起工作让调用先返回；宿主应为自己的阻塞
设置收敛条件。映射器只能映射当前行，不应重新执行 SQL、操作事务或保留未完成的子工作。

结果切片独立，不深复制业务类型的对象图；映射器须为每行产生符合业务寿命的结果。行数与列数上限
不约束单列字节数、驱动解析内存或业务对象图，宿主仍需限制查询列、值大小和解码器分配。

## 必需单行与可选单行

同一 Query 还提供 One 与 Optional，都只映射结果首行，不验证唯一性，不按集合 MaxRows 扫描
额外行。多行时选择 SQL 返回顺序中的第一行，宿主须通过唯一条件或明确 ORDER BY 保证业务顺序。
不自动增加 LIMIT，关闭结果时驱动仍可能读取剩余响应，服务器执行成本和关闭期限由原 SQL 与
连接器 I/O 配置约束。

```go
var account Account
err = orders.Run(ctx, func(txCtx context.Context) error {
    var err error
    account, err = query.One(txCtx, []any{id})
    return err
})
if err != nil {
    return err
}
```

One 无行时返回零值与 ErrNotFound，errors.Is 可以识别。在事务内未命中先保留 rollback-only，
即使调用方忽略该错误，外层仍只能回滚。普通池外的正常空结果在实际关闭确认后作为业务未命中交付，
不把它记成连接故障，健康连接仍可返池。需要允许缺失并继续时，使用
`value, found, err := query.Optional(txCtx, []any{id})`：空结果为零值、false、nil，不把业务值的
零值当作是否命中的依据；成功首行返回 true。

两种入口都沿用原行列门禁、一次 Scan、真实 Scanner/defer 等待、晚到扫描拒绝及 Rows/Stmt.Close
责任。关闭或解码失败不交付已经映射的首行。One 的正常未命中记录 DEBUG，不进入警告或 ERROR
副本；成功完成的空读取同样解除之前固定类别的故障观察。

## 单列标量

NewScalarQuery[T] 接收 ScalarQueryConfig 的 Method 和 Nodes，冻结单列映射及一行集合上限，
不需要提供 Decode。目录方法仍须是同源 mysql/query，事务模式按原声明冻结，模板必须等于最终渲染 SQL。
实际结果必须刚好一列，否则在 Next 与转换前返回 ErrScalarColumns，不把额外列静默当作有效标量。
该检查包括没有数据行的结果，列类型在实际读取时按 database/sql 的转换合同核对。

```go
countText, err := namapper_core.SQLText("SELECT COUNT(*) FROM account")
if err != nil {
    return err
}
countCatalog, err := namapper_core.NewMapperMethodCatalog([]namapper_core.MapperMethodConfig{
    {
        Method:      "accounts.Reader.Count",
        Mapper:      "accounts.Reader",
        Driver:      "mysql",
        Datasource:  "orders",
        Operation:   "query",
        TxMode:      "mandatory",
        SQLTemplate: "SELECT COUNT(*) FROM account",
    },
})
if err != nil {
    return err
}
countClient, err := namapper.NewClient(startupCtx, namapper.ClientConfig{
    Source:  orders,
    Catalog: countCatalog,
})
if err != nil {
    return err
}
countQuery, err := namapper.NewScalarQuery[int64](startupCtx, countClient, namapper.ScalarQueryConfig{
    Method: "accounts.Reader.Count",
    Nodes: []namapper_core.SQLNode{
        countText,
    },
})
if err != nil {
    return err
}
var count int64
err = orders.Run(ctx, func(txCtx context.Context) error {
    var err error
    count, err = countQuery.One(txCtx, nil)
    return err
})
if err != nil {
    return err
}
```

返回的 Query[T] 使用 One 取必需首值、Optional 取可选首值。Run 仍是集合入口，至多收集一行，
出现第二行返回 ErrRowCapacity；One 与 Optional 不验证唯一性。SQL 应自行限制执行成本和顺序。

T 可以是受 database/sql 支持的整数、布尔、字符串、字节、时间、可空目标或直接 sql.Scanner。
整数按目标位宽转换，uint64 高位不会先经浮点数。[]byte 结果独立复制；自定义 Scanner 继续承担
自己的对象图与阻塞收敛责任。指针目标和 sql.RawBytes 沿用行作用域门禁，不自动做 JSON 或结构体
字段映射；不支持的转换在本次原事务中失败，并保留 rollback-only。

SQL NULL 与没有结果行分别处理：T 为 *int64 时 NULL 是成功的 nil 值；T 为 sql.Null[int64] 时
为 Valid=false；Optional 此时仍返回 found=true。非可空 int64 接收 NULL 返回转换失败，
没有结果行则遵守 One 的 ErrNotFound 或 Optional 的 found=false 合同。

## 同步逐行结果流

NewStreamQuery[T] 接收 StreamQueryConfig[T]，字段与 QueryConfig 相同：Method、Nodes、MaxRows、Decode。
目录 Operation 必须为 stream、TxMode 必须为 auto，其余驱动、来源、静态模板和行列映射合同不变。
方法在原同源事务中复用原连接，确实无 SQL 作用域时借原普通池，池外须开启 Source.MaxConnections；
跨来源、同名新代际、默认事务、过期事务、独占会话或手工普通借用不能退回另一池。

流按行调用同步消费者，不收集完整切片。以下 nodes、preparedSQL、Account 和 orders 沿用前述准备，
startupCtx 为独立启动 context：

```go
flowCatalog, err := namapper_core.NewMapperMethodCatalog([]namapper_core.MapperMethodConfig{
    {
        Method:      "accounts.Reader.Flow",
        Mapper:      "accounts.Reader",
        Driver:      "mysql",
        Datasource:  "orders",
        Operation:   "stream",
        TxMode:      "auto",
        SQLTemplate: preparedSQL,
    },
})
if err != nil {
    return err
}
flowClient, err := namapper.NewClient(startupCtx, namapper.ClientConfig{
    Source:  orders,
    Catalog: flowCatalog,
})
if err != nil {
    return err
}
flow, err := namapper.NewStreamQuery(startupCtx, flowClient, namapper.StreamQueryConfig[Account]{
    Method:  "accounts.Reader.Flow",
    Nodes:   nodes,
    MaxRows: 1000,
    Decode: func(row namapper.Row) (Account, error) {
        var account Account
        err := row.Scan(&account.ID, &account.Amount)
        return account, err
    },
})
if err != nil {
    return err
}
result, err := flow.Run(ctx, []any{id}, func(account Account) (bool, error) {
    // 同步完成当前行的消费；需要提前停止时返回false。
    return true, nil
})
if err != nil {
    return err
}
_ = result
```

消费者返回 true 继续、false 主动停止，错误立即停止并可通过 errors.Is/As 识别原原因。
StreamResult.Rows 表示已经进入消费者的完整行数，包括消费者返回错误的那一行；Exhausted 只表示
真实读取到无错误 EOF，空流成功为0和true。主动停止成功为已交付数和false，不把正常停止当作驱动故障，
实际关闭确认后健康池连接可复用。失败也保留此前交付数，不能据此忽略错误或撤销已经产生的外部效果；
EOF 事实本身不证明后续 Rows/Stmt 关闭成功或外层已提交。

MaxRows 为1至65536的本次交付总预算，超限的下一行不进入解码器或消费者，返回 ErrRowCapacity；
它不限制服务器工作量、驱动缓冲、单列或宿主对象图。消费者自行保存全部行仍会占用相应内存。
构造和零值 Run 不取得连接，调用 Run 后才实际准备和读取，不返回需要自行 Close 的拥有型游标，
不依赖 finalizer 或后台清理。

Decode、Scanner、消费者及其 defer 都在同一同步责任内。解码后再次核对取消，已经失效的预算不再
进入下一个消费步骤；正在运行的消费者不能被观察期限抢占，必须自行收敛且等待派生工作。消费者
不得重入 SQL、控制事务或把 Row/连接泄漏到未等待的任务。主动停止仍等待驱动实际关闭剩余响应，
不能把消费者停止当作服务器已经停止执行。

空消费者或参数数量不符在 SQL 前拒绝；事务内先保留 rollback-only。消费、映射、容量、读取或关闭
失败被忽略后，原事务也不能提交此前写入。池外已自动提交的数据库效果和消费者的外部效果不受
本地回滚保护。ErrStreamFailed 为稳定流失败类别，默认摘要不包含原始 SQL、值或错误正文。

流共用 Client.Calls 和 Client.Database 的静态方法身份。成功 EOF 或主动停止且关闭确认后，数据库
Rows 累加本次交付数；失败时数据库 Rows 记0，StreamResult 仍保留此前交付事实。数据库 Open 包含
消费者、Scanner/defer、Rows/Stmt 关闭和同步分类，终态 stream 日志仍保留原 Source 与逻辑调用。
这里的数据库耗时继续包含消费者处理；独立流事实由Client.Streams提供，不能把它当作纯服务器执行时间。

Client.Streams按同一固定目录返回独立快照，只在已经取得原连接并进入实际执行后开始记录；声明构造、
缺少资格、参数或消费者拒绝、普通取池失败均不产生流。Open持续到真实消费、Rows/Stmt关闭和原执行
收尾完成；后续数据库错误分类及终态日志另由Database、Calls和Source持有责任。

| 字段 | 含义 |
| --- | --- |
| Completed | completed为真实EOF，stopped为主动停止，error为失败，cancelled为实际context取消或Goexit，panic为原调用栈异常 |
| Rows | 已进入消费者的行数，包含随后失败、取消或异常前的部分交付；与Database只计成功确认行数的规则不同 |
| TimeToFirstRow | 实际执行开始到第一行进入消费者的时间，每个有交付的流只记一次，消费者仍运行时即可看到 |
| Lifetimes | 从实际执行开始到全部真实消费与SQL收尾结束的客户端占用，排除此前取池等待 |
| Consumers | 同步消费者及其defer的处理时间累计 |
| Active | 同次Lifetimes减去Consumers，包含Prepare、读取、扫描、解码、关闭及框架执行，不等同于纯服务器耗时 |

Lifetimes、Active和Consumers均按成功、失败、取消三类累计；主动停止属成功。三类时长的同一快照
内部自洽，累计未饱和时Lifetimes等于Active加Consumers。首行、Active和Consumers沿固定十五个
有限延迟上界及无限桶；Lifetimes单独使用100毫秒至1小时的十一有限上界及无限桶，通过
MapperStreamLifetimeBounds读取。生命周期仅使用Buckets前十二槽，其余四槽保持零。完整纳秒与
累计饱和事实保留，不按SQL、参数、任务名或原错误扩张维度。不同方法及Calls、Database、
Streams之间不提供整体原子快照。

本接口不返回拥有型游标，声明构造或尚未开始Run不会持有连接，因此没有未poll游标丢弃指标。
主动停止是明确的stopped终态；已有消费者取消后仍等其真实defer，不能把取消请求当作Open已经归零。

## 集合查询缓存

NewCachedQuery(ctx, query, config)将一个已经绑定的Query与CachedQueryConfig组合为独立CachedQuery。
接受模式为auto或never的集合查询；Run(ctx, args)的参数数量及类型须与冻结Parameters完全一致。
原Query的Run、One、Optional、标量和流入口保持各自声明语义，不因构造CachedQuery而自动启用缓存。

| 配置 | 含义 |
| --- | --- |
| Cache | 显式有界 SingleFlightMapperL2Cache。nil 时绑定当前[应用默认 L2](../napp/README.md#mapper-默认-redis-l2) |
| Codec | 必填的CacheCodec[[]T]，不自动选择JSON或默认类型布局 |
| Catalog | 固定MapperCacheCatalog，目标项必须声明HasCachedQuery为true |
| Namespace | 以mysql:原Source名称:开头的完整物理命名空间，宿主负责包含固定租户及授权域 |
| TTLMillis | 可选冻结毫秒TTL，实际语义和合法范围由原后端政策决定 |
| Parameters | 按prepared位置声明CacheSQLParameter的Kind与Nullable，数量必须等于静态SQL绑定数 |
| CacheErrors | 默认MapperCacheErrorsStrict；可显式选择MapperCacheErrorsBypass，原准入、预算与SQL保护继续有效 |

初始化冻结原查询、owner、codec、目录、命名空间、TTL与完整参数合同，不执行缓存或SQL。
SQL及解码器必须受信，查询须只读且适合共享结果，不应依赖临时表、连接会话变量、随机值或每次调用的副作用。
同一命名空间及SQL的全部使用者必须具有相同的结果类型、编码与授权语义；名称前缀不授予业务权限。
每次调用只接受实际SQL参数，不接收另一组可偏离SQL的缓存身份。
CacheSQLTimestampMicros可显式绑定time.Time，SQL与缓存摘要共用UTC微秒规范值；原时区、纳秒尾部不参与身份。
年份、零值与NULL边界遵循核心合同；数据库列精度和会话时区须由宿主与SQL配置保持一致。
CacheSQLJSON可显式绑定NewCacheSQLJSONValue冻结的JSON正文，SQL文本与结构化缓存身份同源；不接受Nullable或nil。
JSON null与SQL NULL必须分开建模，SQL须明确JSON类型转换，普通文本不会被自动解析。
CacheSQLCalendarDate保留time.Time自身的日历年月日，以UTC零时绑定SQL DATE；不先转换瞬间时区，也不保留时分秒。
CacheSQLClockTimeMicros仅保留一天内时分秒并向下截断至微秒，以文本绑定SQL TIME；日期与时区不参与身份。
Parameters使用[规范SQL参数合同](../namapper-core/README.md#规范sql参数与共享身份)，
支持布尔、有符号整数、完整无符号整数、有限浮点、UTF8文本、有界字节切片、UTC微秒时间、日历日期、钟面时间及受检JSON值。

CachedQueryConfig.HashKeySuffix为nil时使用原完整参数摘要；非nil时按{p0}、{p1}等prepared位置显式生成后缀，
空字符串也表示显式后缀并保留末尾冒号。构造固定原参数声明与模板，未知位置、字节数组引用及语法错误在执行前拒绝。
集合、首行及标量缓存共用此配置，字段始终来自实际SQL使用的同一规范参数快照；原事务内仍不读写共享缓存。
后缀不自动加入未引用参数、不转义标量分隔符；宿主必须避免缺失参数、可空文本与null等身份歧义，
并为共享缓存固定一致的参数类型、后缀策略、结果及授权合同。字段包含标量正文，不能作为普通诊断输出。
实际JSON容器或展开容量拒绝发生在缓存SDK与SQL尝试之前；CacheErrorsBypass不改变此参数身份门禁。

类型、Nullable与字节预算在任何缓存读取或SQL尝试之前完整裁决；普通路径先取得原来源借用，
事务路径先取得原独占连接槽，再同步解除Valuer与指针，Valuer每次调用只执行一次，命中同样不能跳过转换或声明检查。
规范prepared值与最终SQL字段来自同一不可变参数组，字节逐项复制，不从可变业务对象重复生成摘要。
同源事务中也使用相同规范值合同，但继续完全绕过共享缓存；转换回调重入原事务SQL槽仍拒绝并保留rollback-only。

独立路径先通过原事务模式、参数数量和原Source普通连接准入，再读取缓存。
命中仍借用原池连接，但不执行prepared查询或BEGIN；原取池等待照常观测，缓存命中不增加数据库尝试。
原Source停止准入后，旧缓存句柄不能用命中结果绕过关闭；已经接纳的调用保留真实缓存SDK、codec、defer及诊断责任。
auto存在同源事务时直接查询原事务视图，不读取或写入共享缓存；never在事务内继续拒绝并保护原事务。

独立未命中按原owner合并回源，等待许可后复读，仍缺失才执行本次查询并编码写入。
SQL、行映射和资源关闭使用原数据库观察；编码、缓存等待与缓存SDK不计为数据库执行时间。
命中解码仍须满足原MaxRows，返回独立外层结果切片，元素对象图遵守原codec的业务所有权合同。
空集合可以缓存。默认采用严格错误语义：读取、编码、写入、解码或历史迁移回写失败均返回错误与零结果，
不把坏值或后端错误当作未命中，不自动重跑已经完成的SQL。
codec建议迁移时，仅在完整解码和行数核验后按当前格式回写，不为判断迁移重复调用解码器。

缓存及迁移写入不提供代际栅栏，可能与并发业务清理或其它回源写入交错。
提交后清理和普通缓存回填不能单独保证严格失效顺序；需要该保证时须另行提供原事务与可撤销回写权威。
无绑定查询的Parameters和args均为空。该入口不提供事务内缓存、单行或标量缓存、跨进程合并或崩溃后持久回填。

## 首行查询缓存

NewCachedFirstQuery(ctx, query, config)接受auto或never的非标量Query，沿用CachedQueryConfig的来源、参数、目录和关闭合同。
One(ctx, args)交付必需首行；Optional(ctx, args)交付值、独立found事实及错误。
冷回源只向业务解码器交付首行，后续响应由原Rows.Close收尾，不验证唯一性，也不按完整集合的MaxRows拒绝后续行。
原Query保持原声明与入口行为，构造首行缓存不改变原集合查询。

Codec明确使用CacheCodec[[]T]编码零或一项集合：零项代表不存在，一项代表存在，即使该项本身为零值或nil。
缓存解码超过一项返回ErrRowCapacity，不截断或重新执行SQL。
同一SQL的首行与完整集合形状必须使用分别授权的Namespace；字段身份不额外包含fetch形状。
需要与其它实现交换字节时，双方须配置相同的零或一项编码，不能把默认对象、null与集合编码视为相同格式。

必需One冷回源缺失返回ErrNotFound且不写缓存，不提供负缓存；每次重试仍需重新确认。
Optional正常缺失可以编码并缓存零项集合；随后One命中该空结果返回ErrNotFound，不执行SQL。
实际冷查询缺失计入数据库未命中，缓存空结果的必需缺失计入缓存逻辑路径，正常未命中不记为缓存故障。
同源事务完全绕过共享缓存；One缺失在原事务控制域内失败，即使业务忽略该错误，原事务仍只能回滚。
Optional缺失不影响健康事务的提交资格。缓存错误、历史迁移和真实资源排干沿用集合缓存的声明政策。

## 标量查询缓存

NewCachedScalarQuery(ctx, query, config)只接受由NewScalarQuery创建的auto或never查询，返回独立CachedScalarQuery。
One与Optional使用与首行缓存相同的必需缺失、可选缺失、原事务绕过和真实排干合同，不提供集合Run。
冷查询在第一次Next和Scan前确认结果恰好一列，仍由原受控Scan完成类型转换；额外列返回ErrScalarColumns。
每次只读取首值，其余响应由原资源关闭收尾。转换失败不写缓存，事务内被忽略时仍保留rollback-only。

Codec仍明确编码零或一项[]T，而非裸T：无行使用零项；有行的SQL NULL按T的可空合同表示为一项nil或可空类型值。
因此Optional的found表达行是否存在，不表达列是否为NULL。非可空T接收SQL NULL的转换错误不能当作无行。
完整整数、文本和字节的编码与所有权由显式codec负责，双方交换缓存时必须使用一致格式。
命中只执行codec解码，不重放SQL Scan或Scanner副作用；类型校验与业务校验应由适合共享结果的codec完整履行。
标量、行对象与完整集合须使用分别授权的Namespace；异常多项缓存结果仍返回ErrRowCapacity，不截断、不自动重跑SQL。

## 缓存故障策略

CachedQueryConfig.CacheErrors在构造时冻结，适用于集合、首行与标量缓存。零值MapperCacheErrorsStrict保留严格失败语义，
未知枚举值拒绝。显式MapperCacheErrorsBypass允许以下处理，所有动作继续使用原参数快照、原连接及原调用预算：

| 故障位置 | 显式绕过行为 |
| --- | --- |
| 后端读取失败，尚未进入本次loader | 在原Source借用中执行一次原查询，不重新进入缓存或回写 |
| 缓存命中后codec解码失败 | 在原Source借用中执行一次原查询，不把坏编码当作缓存未命中或覆盖它 |
| 原SQL及资源关闭已成功，随后编码或写入失败 | 交付本次已经完整取得的原值，不重复执行SQL或解码这些原值 |
| 合法命中完整解码后，历史格式迁移失败 | 交付已经核验的命中值，不执行SQL或再次迁移 |

原SQL、扫描、行映射和关闭失败始终返回错误；绕过策略不会额外重试已经开始的数据库操作。
入口关闭、总容量、互斥表容量、等待取消、非法TTL及原缓存编码容量拒绝不触发SQL绕过；
命中解码后的行数上限继续执行。原调用预算失效时不交付绕过结果，不重建后台context或刷新期限。
同源事务始终完全绕过共享缓存，never的作用域拒绝和必需结果缺失的rollback-only保持原语义。

绕过只放弃本次缓存路径，不取得后续缓存写入资格。迁移写回被拒绝时可交付此前已合法读取和解码的值，
但不越过拒绝继续缓存动作。普通回填和迁移仍无代际栅栏，不能提供严格失效顺序。
读取失败后，缓存SDK责任已经真实结束；后续SQL仍由原Source借用负责，缓存owner关闭不会冒充SQL已经结束。
宿主应先排干原Source，再排干缓存owner，最后关闭借用后端。
受控绕过记录固定声明级WARN并累计抑制次数；只有下一次完整缓存路径成功才记录恢复INFO，单纯SQL绕过成功不算缓存恢复。

## 缓存事件观察

Client.CacheEvents()返回固定绑定原client统计域的MapperCacheEventReader，Snapshot按原方法目录交付十二类计数。
每个client使用独立计数域，默认不安装全局指标、不创建队列、不把namespace、字段或原始错误放进标签。
公开client变量重赋、原Source或缓存owner关闭不改变已有读者，读者不取得SQL、缓存写入或关闭资格。
本入口适用于显式CachedQuery、CachedFirstQuery与CachedScalarQuery；普通Query、流与写命令不伪造缓存事件。

| 实际挂点 | 计数 |
| --- | --- |
| 合并加载完整成功并确认写入 | Miss、Load、Put各一次 |
| 确认必需结果缺失且不写缓存 | Miss、Load各一次，不计LoadError或Put |
| 首次读取或取得字段许可后命中 | Hit或HitAfterWait，随后仍可能有DecodeError |
| 原事务槽与参数通过后绕过共享缓存 | Bypass一次，不增加缓存读写 |
| 显式故障绕过选择 | Bypass一次，表示选择而非SQL成功 |
| 合并加载路径失败 | LoadError一次，并按确认阶段补充GetError、EncodeError或PutError |
| 缓存解码或结果行数核验失败 | DecodeError一次，不把原SQL行映射错误归到缓存解码 |
| 同快照字段身份构造失败 | HashKeyError一次，不把普通参数类型拒绝伪装成字段失败 |
| 历史迁移编码或写回失败 | EncodeError或PutError，仍保留原Hit事实 |
| 历史迁移写回确认 | Put一次，不增加Load或数据库尝试 |

Miss与Load在原SQL、Rows/Stmt关闭、数据库观察及合并加载成功之后确认；编码或写回失败不伪造加载完整成功。
可选空结果可以成功写入；已有空结果被One判定为业务缺失时仍是Hit，不计缓存故障。
来源、参数与事务资格在缓存路径前拒绝时不产生缓存事件；进入缓存路径后的owner拒绝属于LoadError。
GetError与PutError描述对应阶段失败，可能包括原预算失效，不证明后端实际收到命令。
事件可共存且会饱和，不能求和后当作逻辑调用或SQL次数；数据库尝试继续以Database快照为准。
快照中每个方法内部自洽，不同方法不是同一时刻的原子快照；固定事件详情见[核心统计合同](../namapper-core/README.md#固定缓存事件统计)。

Client.CacheMetrics(limits)直接固定该client实际使用的缓存读者，构造独立MapperCacheMetricsSource。
每个方法需要十三条系列，容量不足整体拒绝，构造和采集不执行SQL或缓存操作。
该入口与原Client.Metrics的逻辑、数据库和流指标域独立，不扩张原入口的族或系列预算。
返回源可显式调用Snapshot、Prometheus或Neutral；原Source关闭和公开client重赋不改绑已有源。
中立目录、固定标签域、采集标签字节及文本正文各自执行独立预算，不安装全局出口或HTTP服务。

## 写命令与结果

NewCommand 接收 CommandConfig，冻结 Method、Nodes 与正 MaxAffectedRows。目录中的 Driver、
Datasource、TxMode、SQLTemplate 遵守相同来源合同，Operation 只接受 insert、update、delete，
渲染后 SQL 的首词须与声明一致，大小写不敏感。当前不支持 WITH 前导写入或 execute/DDL 入口。
SQL 必须受信，目标表须使用事务存储引擎；触发器及其它副作用同样需要宿主确认可以随事务回滚。

CommandConfig 可选提供 CacheClear，类型为 CommandCacheClearConfig：

| 字段 | 含义 |
| --- | --- |
| Cache | 显式 SingleFlightMapperL2Cache，nil 时绑定当前[应用默认 L2](../napp/README.md#mapper-默认-redis-l2) |
| Catalog | 原固定 MapperCacheCatalog，提供完整静态命名空间目录 |
| Namespace | 已授权的物理缓存命名空间，须由宿主包含后端、来源及业务授权域 |
| FlushRefs | 是否同时清理目录的一层正向与反向关联 |

NewCommand冻结原owner及目录生成的完整目标，不从运行期请求选择缓存或扩张关联。
每次Run先通过原Source与参数数量门禁，再预留一次清理容量；缓存关闭、容量或目标预算拒绝发生在SQL前，
不增加数据库尝试，失败被忽略也使原事务只能回滚。SQL、结果核验、语句关闭和数据库诊断全部成功后，
才在原物理事务的AfterCommit账本登记清理；通知容量不足同样使事务只能回滚，并撤销本次预留。
每个成功命令独立登记，不合并不同写入的目标，零影响量也保留清理意图。

CommandResult.CacheClear在启用该能力时返回只读观察句柄；Run成功仍只证明本条执行及登记完成。
必须退出登记事务后再调用CacheClear.Wait(ctx)，否则会等待自身提交。
确认提交后使用原最外层回调context执行清理，不携带已结束事务，也不刷新期限。
清理失败、panic或Goexit保留独立报告和原因，不改写已经确认的数据库提交；不能因此自动重执业务事务。
原回调预算失效时，尚未开始的删除会跳过，宿主须按报告处理缓存可能仍旧的后果。

回滚、提交被拒绝或结果未知时不删除缓存，Wait返回natx.ErrCommitUnconfirmed及零尝试报告；
该错误只表示没有确认提交，不能证明数据库已经回滚。每个成功登记保留一份本地观察goroutine，
待裁决期间由预留的MaxInFlight容量约束；确认提交时先等观察栈退出，再执行原票据，
未确认时观察栈撤销票据。观察Wait超时不撤销执行权，且可再次等待真实结果。
关闭应先等待原Source事务及通知结束，再确认缓存owner排干，最后关闭借用后端。
尚未裁决的事务仍占用缓存容量，缓存Close超时不会提前回收责任。

此能力不持久化失效意图，不处理进程崩溃后的补偿，不提供跨命名空间事务或在途回源写回栅栏。
需要崩溃后继续投递时，宿主应在业务事务内记录持久意图并使用相应投递机制。

以下写目录可与查询目录在启动时统一装配，orders 仍为宿主的同一个命名 Source：

```go
prefix, err := namapper_core.SQLText("UPDATE account SET amount = ")
if err != nil {
    return err
}
condition, err := namapper_core.SQLText(" WHERE id = ")
if err != nil {
    return err
}
writeNodes := []namapper_core.SQLNode{
    prefix,
    namapper_core.SQLBind(),
    condition,
    namapper_core.SQLBind(),
}
writeSQL, _, err := namapper_core.RenderMySQL(writeNodes)
if err != nil {
    return err
}
writeCatalog, err := namapper_core.NewMapperMethodCatalog([]namapper_core.MapperMethodConfig{
    {
        Method:      "accounts.Writer.Update",
        Mapper:      "accounts.Writer",
        Driver:      "mysql",
        Datasource:  "orders",
        Operation:   "update",
        TxMode:      "mandatory",
        SQLTemplate: writeSQL,
    },
})
if err != nil {
    return err
}
writer, err := namapper.NewClient(startupCtx, namapper.ClientConfig{
    Source:  orders,
    Catalog: writeCatalog,
})
if err != nil {
    return err
}
update, err := namapper.NewCommand(startupCtx, writer, namapper.CommandConfig{
    Method:          "accounts.Writer.Update",
    Nodes:           writeNodes,
    MaxAffectedRows: 1,
})
if err != nil {
    return err
}
var outcome namapper.CommandResult
err = orders.Run(ctx, func(txCtx context.Context) error {
    var err error
    outcome, err = update.Run(txCtx, []any{amount, id})
    return err
})
if err != nil {
    return err
}
```

Command.Run 真实 Prepare/Exec 后完整读取 RowsAffected 与 LastInsertID，并等待 Stmt.Close。
两个字段使用 uint64 保留 MySQL 协议位宽，生成 ID 超过 int64 上限也不会截断。零影响合法，
不自动解释为未找到；影响量沿用连接器的 MySQL CLIENT_FOUND_ROWS 策略，宿主须固定该策略。
LastInsertID 直接表示本条服务器响应，普通 UPDATE/DELETE 通常为零；不推算连续 ID，也不把它
当作外层提交证据。最终是否提交仍以 Source.Run 的外层结果为准。

MaxAffectedRows 是执行后的提交门禁，不限制服务器已经执行的工作量。超过上限返回
ErrAffectedCapacity，并在诊断前把原事务保留为 rollback-only；即使错误被忽略，也不能提交本条
或此前的部分写入。该保护不撤销非事务表、外部调用或隐式提交的副作用。元数据、驱动或关闭失败
均返回零 CommandResult，ErrCommandFailed 保留原原因；结果信息不完整可识别为 ErrCommandResult。

## 事务结果与关闭责任

mandatory 查询与 Command.Run 必须收到原 Source.Run 传播的 context；auto 在同源事务中也遵守这一规则。
缺少 mandatory 事务、默认事务、其它来源、同名新代际或独占 Session 都不回退到另一池或新建事务。
只有通过原声明和独立作用域门禁的 auto/never 可借原普通池。同源嵌套先复验来源，参数、驱动、容量、解码及关闭失败
在日志前保留为原事务的 rollback-only；即使调用者忽略错误，外层也不能提交之前的部分写入。

方法成功只表示本次语句和收尾完成，原事务之后仍可能回滚或提交未知。外层返回、提交证据和
显式恢复责任沿用 natx，不自动重放语句、参数回调或解码器。宿主回调的数据库外副作用不受本地事务回滚保护。

Rows 和 Stmt 的实际 Close 以及已准入扫描都在原事务责任内，失败不因后续关闭错误而被覆盖。
Source.Close 等待超时保留尚未退出的责任，可再次观察；来源停止后已受理事务继续完成原有工作。
宿主应在事务作用域内等待查询完成，关闭新入口后等待 Source 排干，再关闭池。

默认错误只显示固定阶段，ErrQueryFailed 及 errors.Is/As 保留原原因；原原因可能包含敏感驱动或
业务材料，需要显式处理和脱敏。ErrArgumentCount、ErrRowCapacity、ErrColumnCapacity 与各行作用域
错误可单独识别，普通格式化不展开 SQL、参数、解码器或原始失败。

## 慢执行阈值与计数

ClientConfig.SlowThresholds可显式绑定原目录的冻结阈值；省略时统一1000毫秒。默认和每方法覆盖均为
1至300000毫秒，达到阈值即命中，原始纳秒不截断为毫秒。以下catalog与orders须为该client实际使用的原对象：

```go
slowThresholds, err := namapper_core.NewMapperSlowThresholds(catalog, namapper_core.MapperSlowThresholdConfig{
    DefaultMilliseconds: 1000,
    Methods: []namapper_core.MapperSlowMethodThreshold{
        {
            Method:       "accounts.Reader.Find",
            Milliseconds: 250,
        },
    },
})
if err != nil {
    return err
}
client, err := namapper.NewClient(startupCtx, namapper.ClientConfig{
    Source:         orders,
    Catalog:        catalog,
    SlowThresholds: slowThresholds,
})
if err != nil {
    return err
}
```

方法覆盖必须精确属于原目录，重复、未知或同名新目录策略拒绝。配置构造后不可按请求改变，公开
阈值句柄重新赋值不改变已创建client的计数规则。SlowThresholdMilliseconds交付生效值，Slow为累计
命中数，超量饱和；阈值只用于观测，不刷新预算、取消查询或自动重放。

普通query与command在Database中按本条真实执行范围计慢；结果流只在Streams按Active计慢，
排除同步消费者及其defer，避免下游处理抬高数据库慢计数。失败、取消或异常在真实终态仍可计慢，
Source/args/consumer预检和普通取池失败均不产生慢尝试。阈值可配合以下日志策略使用；
可显式绑定下述通知策略；完整应用SQL观测自动装配仍由宿主负责。

## 慢执行日志

NewClient默认安装原目录策略：启用、WARN、冷却0、不带SQL，使用同一份SlowThresholds；
未声明阈值时为1000毫秒。ClientConfig.SlowLogPolicy可显式提供原目录政策，此时不能同时声明
SlowThresholds，以免指标与事件使用不同阈值。同名新目录或非nil零值政策拒绝，原公开句柄被重新
赋值不改变已绑定client。显式复用同一政策的多个client共享每方法冷却与许可累计；默认client各自独立。

```go
logConfig := namapper_core.DefaultMapperSlowLogConfig()
logConfig.CooldownMilliseconds = 60000
policy, err := namapper_core.NewMapperSlowLogPolicy(catalog, slowThresholds, logConfig)
if err != nil {
    return err
}
client, err := namapper.NewClient(startupCtx, namapper.ClientConfig{
    Source:        orders,
    Catalog:       catalog,
    SlowLogPolicy: policy,
})
if err != nil {
    return err
}
```

策略级别只接受Info、Warn或Error，冷却0至24小时，SQL字符预算128至16384。零冷却每次慢事件均
取得许可，正冷却为每个静态方法独立的单调窗口，下次允许时附带suppressed；没有定时补发。
启用的执行错误事件优先，不同时发慢事件或消耗慢冷却窗口，错误冷却抑制也不退回慢事件；
明确停用错误事件时，实际驱动和映射失败仍可按原阈值选择慢事件。
正常未命中和协作取消仍可按真实慢时长输出，错误、取消与慢执行的指标累计规则保持独立。

普通query/command使用数据库报告中的同一原始Duration，stream只使用流报告中的Active，
事件duration_ns保留完整纳秒；流事件另带consumer_ns、lifetime_ns和stream_outcome。
真实Rows/Stmt关闭、失败保护及累计发布先于日志；日志阻塞期间Calls和原Source责任仍保持，
但数据库与流耗时已经完成，不把慢日志写入时间反向算入数据库耗时。没有后台日志代理或提前释放。

默认字段为原来源代际、静态槽位、固定outcome、阈值、耗时、许可sequence和抑制数。
只有显式IncludeSQL才预先清理并裁剪原静态SQLTemplate，控制字符替换为空格，按Unicode字符上限截断；
不会展开绑定参数、扫描结果、连接串、原错误或数据库错误码。模板本身可能含业务字面量，应由宿主决定是否允许输出。
Client.SlowLogs返回独立的Slow、Allowed、Suppressed、PendingSuppressed与Saturated快照，
只覆盖已选择为慢事件的调用；Allowed表示政策许可，日志级别过滤或输出失败不会退还，不能解释为实际写入成功。

应用配置可用napp的[慢日志配置投影](../napp/README.md#mapper慢日志配置投影)，从同一ConfigSnapshot按全局、
数据源和原方法逐叶冻结SlowLogPolicy，再显式交给NewClient；本组件不自动加载配置或更换已绑定策略。

## 真实终态通知

ClientConfig.AlertPolicy可显式绑定[原方法通知策略](../namapper-core/README.md#显式有界sql通知策略)。
nil默认停用，不创建通知队列、窗口或后台任务。非nil必须属于原Catalog，并与本client的
SlowThresholds或SlowLogPolicy逐方法完整阈值相同；同名新目录、零值政策或不同阈值在准备期整体拒绝。
准备在访问宿主context前冻结原政策，公开句柄重新赋值不改变已绑定的路由、身份或窗口。

```go
slowAlert, errorAlert := namapper_core.DefaultMapperAlertRules()
slowAlert.Enabled, errorAlert.Enabled = true, true
slowAlert.Route, errorAlert.Route = slowRoute, errorRoute
alerts, err := namapper_core.NewMapperAlertPolicy(catalog, slowThresholds, identity, slowAlert, errorAlert)
if err != nil {
    return err
}
client, err := namapper.NewClient(startupCtx, namapper.ClientConfig{
    Source:         orders,
    Catalog:        catalog,
    SlowThresholds: slowThresholds,
    AlertPolicy:    alerts,
})
```

slowRoute与errorRoute由宿主持有的有界通知运行时提供，identity为显式冻结的部署身份。
本组件不登记渠道实现或安装进程通知服务。查询、单行、标量及命令共用真实数据库完成报告，
结果流使用同次报告的Active，排除同步消费者及其defer；取池、逻辑调用和完整流寿命不代替SQL耗时。
实际驱动、映射及Rows/Stmt关闭退出后，先发布原数据库或流累计，再尝试通知，随后才执行日志。
通知期间仍保留原Source责任；同步异常展开也读取真实报告，panic原值和Goexit保持原传播。
异常或取消只有达到慢阈值才允许慢通知，不属于执行错误通知。

已启用并接线的执行错误优先，冷却或队列拒绝后不补发慢通知。只有错误规则停用或未接线，
慢规则才独立选择；日志开关和冷却不控制通知。参数或来源预检、未取到连接等没有实际尝试，
不产生Mapper SQL通知。通知失败、满队列、停止或未安装default不改变SQL原结果与失败保护，
不撤销已确认的rollback-only，也不替代原Rows、Stmt、物理连接及defer排干。

消息只携带固定目录元数据、原时长、固定结果及冻结部署身份；默认无SQL、参数、TraceID或原始错误。
IncludeSQL必须在通知规则中单独显式开启，只输出有界prepared模板。
client.Alerts()返回原政策固定窗口快照和是否已配置；显式共享政策的client共享窗口与计数。
Allowed只表示许可，Enqueued只表示进入原队列，均不代表渠道送达。来源或client没有队列关闭权。
应用配置解析与渠道生命周期须由宿主显式装配。

## 执行错误日志

NewClient默认安装原目录MapperErrorLogPolicy：启用、ERROR、冷却0、不带SQL，允许有界数据库代码。
ClientConfig.ErrorLogPolicy可显式提供原目录政策，同名新目录或非nil零值拒绝。
原来源、目录、慢政策和错误政策都在宿主context回调前捕获，公开句柄重赋不改变已绑定client。
默认各client独立；显式共享同一政策才共享每方法及结果分类的冷却与累计。

```go
errorConfig := namapper_core.DefaultMapperErrorLogConfig()
errorConfig.Level = slog.LevelWarn
errorConfig.CooldownMilliseconds = 60000
errorPolicy, err := namapper_core.NewMapperErrorLogPolicy(catalog, errorConfig)
if err != nil {
    return err
}
client, err := namapper.NewClient(startupCtx, namapper.ClientConfig{
    Source:         orders,
    Catalog:        catalog,
    ErrorLogPolicy: errorPolicy,
})
if err != nil {
    return err
}
```

错误政策覆盖实际数据库驱动、行映射、消费者及命令结果协议失败，级别仅WARN或ERROR。
每方法及固定outcome独立冷却，零冷却逐次许可，正冷却的下一许可携带此前抑制数；
不同错误分类不争用同一窗口，不按错误文本或数据库代码建立状态。
来源、参数、容量拒绝以及真实关闭失败、异常退出保留独立的保护诊断，不消耗该政策或因停用而消失。
取消和正常未命中保持原分类，不伪装成执行错误。

事件沿原query_failed、stream_failed或command_failed操作并带event=execution_error，
包括固定outcome、完整duration_ns、确认rows、slow事实、许可sequence与suppressed。
流仅使用本次报告的Active，另带consumer_ns与lifetime_ns；数据库累计先结束，
错误日志与其defer真正退出前仍保留原Source及Calls责任，输出堵塞不提前归还连接或延长数据库耗时。
阶段失败仍保留固定恢复观察，健康执行可输出INFO；阶段恢复的抑制数与ErrorLogs的独立冷却计数分别表示各自门禁事实。

默认仅从已经完成的同一次分类取得实际MySQLError.Number十进制代码，不读取Message，
不为日志再次调用错误对象的Is、As、Unwrap或其它自定义方法。IncludeDatabaseCode=false则省略。
IncludeSQL必须显式启用，模板来自原目录并按Unicode字符预算清理和截断；无绑定参数、结果或原错误文本。
完整政策覆盖、SQL字符及冷却边界见[核心许可策略](../namapper-core/README.md#固定执行错误日志许可策略)。
Client.ErrorLogs返回原目录乘16固定分类的Errors、Allowed、Suppressed、PendingSuppressed与Saturated独立快照；
仅包含实际交该政策的失败，Errors在停用时仍累计，Allowed不证明实际写入成功。
应用可用napp的[执行错误日志配置投影](../napp/README.md#mapper执行错误日志配置投影)，
从原快照逐叶冻结全局、数据源和原方法设置，再显式提供ErrorLogPolicy。

## 事务连接独占槽

mandatory查询和写命令、同源事务中的auto查询及结果流，在参数与来源门禁通过后，
通过原ConnectionWaitMonitor.WithTransactionConnection取得[natx事务独占槽](../natx/README.md#原事务连接的独占执行范围)。
同一原事务只有一个受管连接槽，与client和观察域是否共享无关；同来源的不同client也不能同时取得它。
已占用立即拒绝并保留ErrTxConnectionBusy，查询、流及命令仍通过原方法错误类型暴露该原因，
不阻塞等待当前参与者释放，也不回退到普通池。

槽获取先于数据库尝试观察，竞争拒绝只结束本次逻辑调用，不产生额外数据库或流执行记录。
实际SQL、解码、消费者、Rows/Stmt关闭、原defer及数据库日志完成后才归还槽；
异常展开保留原panic或Goexit及真实清理责任，Source仍等待原调用终态。
流消费者或解码器重入同事务SQL会被拒绝，忽略拒绝也不能恢复外层提交资格。
普通池路径保持原连接容量与生命周期，不取得事务槽；宿主直接使用原DBTX的访问仍须遵守其独立约定，
不要与受管Mapper范围在同一事务中并发混用。

## 取池等待日志

ClientConfig.WaitLogPolicy可显式提供natx.NewConnectionWaitLogPolicy为原Source建立的政策，
与绑定原Catalog的慢执行、错误政策分开验证。nil使用独立的默认停用政策：250毫秒、WARN、60000毫秒冷却。
同名新Source或非nil零值政策返回ErrInvalid；原Source与政策在宿主context回调前捕获，
公开句柄重赋不改变已绑定client。显式共享同一政策才共享来源窗口及许可累计，默认client各自独立。

auto无事务和never的普通查询、One、Optional、Scalar及结果流，通过原Source.WithObservedConnection
固定声明ConnectionPurposeMapper。成功取得连接后先在原来源责任内裁决等待事件，再执行SQL；
既有同源事务使用原事务独占槽，不再取池或消耗取池等待窗口，mandatory命令的外层事务取池也不由本入口计量。
事务槽使用独立的ConnectionWaitTransactionSlot、ConnectionPurposeDirect窗口，只有实际成功获取且超过阈值才产生等待日志。
等待事件通过natx日志目标输出，其级别、原报告纳秒、固定用途、任务及抑制语义见
[显式等待日志](../natx/CONNECTION.md#显式等待日志)，宿主日志过滤须允许natx目标。

等待日志阻塞时，Calls与Source仍在途，Database与Streams尚未开始；
池等待及等待日志都不进入SQL Duration、流Active或慢执行计数。
原预算取消、来源或容量拒绝不产生数据库尝试；等待日志异常仍由原Source收尾，原异常保持传播。
Client.WaitLogs返回原政策两个固定类别的Delayed、Allowed、Suppressed、PendingSuppressed与Saturated独立快照，
包含使用同一显式政策的其它调用，不是完整等待指标或日志写入成功证明。
同代配置可由[napp等待配置计划](../napp/README.md#原来源目录的连接等待日志配置)按原Source目录投影，
再显式传入WaitLogPolicy。政策不自动安装指标出口或超时通知。

## 完整取池等待统计

每个client默认建立独立的原Source完整等待观察域，和默认停用的等待日志分别运行。
`ClientConfig.WaitObserver`可显式提供同一原Source的`natx.ConnectionWaitObserver`，
nil使用独立默认值；零值或同名新Source的观察域返回ErrInvalid。
来源、目录、日志政策及观察域在宿主context回调之前捕获，公开变量重赋不改变已绑定client。

```go
waitObserver, err := natx.NewConnectionWaitObserver(orders)
if err != nil {
    return err
}
client, err := namapper.NewClient(startupCtx, namapper.ClientConfig{
    Source:       orders,
    Catalog:      catalog,
    WaitObserver: waitObserver,
})
if err != nil {
    return err
}
waits, err := client.ConnectionWaits()
```

普通池路径通过原ConnectionWaitMonitor固定声明Mapper用途，只有真实db.Conn才开始计量，
SDK返回即固定唯一耗时终点并分类发布，随后才进行清理证据、SQL或等待日志。
取池成功不因后续SQL、解码、消费或关闭失败改写；真实池超时计Timeout，标准取消计Cancelled，
其它获取失败计Other，不从错误文本推断Closed或Worker。
参数、context、容量或不符合SQL作用域资格的预检拒绝没有获取样本，也不产生数据库尝试。

ConnectionWaits返回五个独立固定快照，含Open、六类完成量、success/failure/cancelled三类完整纳秒及非累积桶。
本client的实际普通池获取产生Mapper用途样本；同源事务的实际独占槽尝试写入第五个Direct单元，
成功为OK、忙槽为Other，计时终点在进入SQL或等待日志之前，不包含连接持有、消费者或诊断。
外层Source.Run的取池由其调用方负责，不计入client默认观察域，槽获取也不伪造取池样本。
显式共享同一observer的其它client或监测入口会共同累计，默认client各自独立；
日志政策共享与完整统计共享分别显式指定，不因共享其中一项而暗中共享另一项。

真实SDK等待期间Open为1；等待日志、业务或defer继续阻塞时，获取Open已归还，
Source与逻辑调用仍持有实际责任，SQL与流Active保持各自的边界。
完整等待统计不受日志启用、阈值或冷却影响，WaitLogs继续只表示延迟事件许可。
固定桶、饱和及统计边界见[natx完整等待观察](../natx/README.md#固定原来源完整等待观察)。
需要指标出口时，可直接使用默认或显式观察域：

```go
waitReader, err := client.WaitMetricsSource(natx.DefaultConnectionWaitMetricsConfig())
if err != nil {
    return err
}
```

该入口只绑定本client实际使用的原观察域，config.Observers必须为空，不能从外部重绑来源。
Reader持续读取原计数，client或Source公开变量重赋不改绑已构造Reader，不取得Source关闭权。
多来源整批目录仍可将显式共享的WaitObserver交给[natx固定等待指标Reader](../natx/README.md#固定等待指标reader)。
随后由宿主接Collector或HTTP入口；Reader不自动导出等待系列、不创建队列或控制连接槽，不取代Source生命周期。

## 执行前拒绝计数

本client的原等待观察域同时记录实际连接资格拒绝：mandatory缺少事务为tx_required，
never遇到原事务为tx_forbidden，原Source身份不符为cross_datasource，
两端已知命名后端不同为cross_driver，真实事务独占槽忙为tx_connection_busy。
每次实际拒绝只记录一次，错误继续保留原Mapper分类和natx原因；忽略失败仍不能恢复原事务提交资格。
never先于子context取消和目标来源选择；普通连接或独占会话标记不冒充事务禁止计数。
已有事务中的取消继续保护原事务；无事务auto的取消由逻辑入口裁决，不产生资格拒绝计数。

```go
rejections, err := client.Rejections()
if err != nil {
    return err
}
rejectionReader, err := client.RejectionMetricsSource(natx.DefaultConnectionRejectionMetricsConfig())
if err != nil {
    return err
}
```

Rejections完整保留七个原因及零值，默认client使用独立原observer，显式共享时包含其它使用者。
RejectionMetricsSource固定原观察域，config.Observers必须为空；独立Reader只有
natx_connection_rejections_total一个counter族，每来源七条固定系列，可与等待Reader显式组合。
来源结束或公开client、Source句柄重赋不改绑已构造Reader，也不赋予任何SQL执行或关闭权限。
资格拒绝不产生数据库或取池样本；忙槽保留真实Other槽获取样本，但不产生物理SQL尝试。
普通参数、已结束事务、取消及零值错误不会被推断为unknown_datasource或registry_unavailable；
这些目录状态须由另一个了解真实注册表的权威显式记录，本client不按请求名称创建回退标签。

## 观测

Client.Calls 返回静态目录的逻辑调用快照。通过原来源和参数数量校验后选择 Database 逻辑路径，
该路径本身不证明 SQL 已经到达服务器。
同一 Query 的 Run、One 与 Optional 共用目录方法身份；One 无行计 NotFound，Optional 的合法
空结果计 OK。计数表示本次方法结果，不能据此推断外层事务已经提交。

Client.Database 返回另一份固定方法快照，包含数据库尝试的 Open、十六类 Completed、确认 Rows、
三类 Durations 及 Saturated。没有原事务、来源不匹配、参数数量不符等执行前拒绝不增加数据库尝试；
声明、逻辑缓存路径及普通快照读取也不产生尝试。一次受理的 Mapper 语句包括实际 Prepare、执行、
读取、映射、元数据和关闭，并保留同步错误分类的责任。Prepare 失败也会计一次，次数不等于服务器
执行次数，不包含宿主直接调用原 DB/Conn 的其它 SQL，也不把外层 BEGIN/COMMIT 当作 Mapper 语句。

Open 保持到实际 Rows/Stmt、宿主 Scanner/defer 及分类完成；等待超时不清零。普通池借用的取池失败仍是执行前拒绝，
成功取池后才进入本条数据库观察。连接返池及物理退役由原 Source 持有，数据库尝试完成不证明这段来源责任已经退出。
完成先于终态日志发布，
慢日志仍持有原事务和逻辑方法责任，数据库完成数可在日志尚未退出时观察到。耗时不包含外层事务的
取池和 Begin，包含本次客户端实际占用及宿主处理，结果流还包含同步消费者处理，不表示服务器纯执行时间。

Rows 累计完整成功集合、首行、关闭已确认的成功流交付数或命令影响量；空 Optional 和零影响命令记零，必需未命中、部分行、
转换或关闭失败不累加。它不表示扫描总量、已提交行数或生成 ID。更新成功后外层回滚或提交未知，也不
抹去本条已经确认完成的客户端事实。完整 uint64 影响量和各累计超量均保留饱和标记，不环绕。

分类使用固定 MySQL 错误类型、数值码、SQLState、标准库结构和本地阶段，不读取错误正文。约束拒绝
计 constraint，1054 等其它服务器错误计 database，本地单列/列容量约束计 schema，宿主映射失败计
decode，参数转换计 encode，命令结果协议失败计 protocol。关闭失败优先计 driver，普通协作取消
计 cancelled。SQLState 为 23000 时的 4025 才按约束拒绝处理，避免不同服务器对同一码赋予不同含义。

实际执行错误先保留为原事务 rollback-only，或由普通查询连接停止后续 SQL，再访问宿主错误的 Is、As 或 Unwrap。宿主错误方法仍须
自行收敛；阻塞、panic 或 Goexit 不会让已发生的失败重新获得提交资格。各方法快照内部自洽，
逻辑与数据库快照、不同方法之间不提供整体原子视图。通知可按上述AlertPolicy显式接线；完整应用SQL配置与指标出口须由宿主装配。

日志通过 nalog.For("namapper")。来源、查询与命令绑定 INFO，普通成功 DEBUG，拒绝和容量 WARN，
驱动、解码和命令结果默认ERROR且可用原错误政策选择WARN或停用；关闭与异常ERROR，协作取消INFO。
固定保护类别和政策各自限频并保留恢复及抑制事实。关闭失败不因
同时取消而降为普通取消。普通诊断字段只含来源代际、目录槽位、固定类别与有界行数，不输出SQL、参数、
连接串、生成ID或原错误；错误事件可带名义驱动数值代码，SQL只有显式IncludeSQL时按对应策略输出。
context中nalog任务标识继续关联，日志管理器由宿主持有。

当前不提供代码生成、自动创建外层事务、DDL、拥有型游标或数据库事件订阅。
共享缓存支持前述显式集合、首行与标量入口，仍受原Source普通借用及完整授权域约束。
写命令的显式提交后清理遵守前述独立结果与非持久边界。业务可以按本入口构造明确的 typed DAO。

## 结构化指标源

client.Metrics(namapper_core.DefaultMapperMetricsLimits())冻结本client的目录和Calls、Database、Streams，
返回只读MapperMetricsSource。创建时核对完整展开序列预算，普通方法143条、stream方法317条；默认
上限100000，可在1至1000000内显式设置。预算不足整体拒绝，不靠省略方法缩减结果。

通过source.Descriptors()和source.Snapshot(ctx)读取固定形状，包含逻辑调用、数据库尝试、部分流交付、
首行、占用与慢执行计数。stream的统一数据库时长排除消费者，原Database原始占用时长保持不变。
标签只来自静态方法、驱动、来源及固定类别，不带SQL、参数、连接串、任务身份或原错误。

source不取得连接或创建后台采集，已结束来源的统计仍可读取；它不授予执行SQL或关闭来源的权限。
完整样本、桶、精度和跨域快照边界见[结构化指标源](../namapper-core/README.md#有界结构化指标源)。
source.Prometheus(ctx, namapper_core.DefaultMapperPrometheusLimits())可取得有界文本：默认1MiB、
最多16MiB，完整uint64直接编码，直方图转换为累计le桶；取消或超限不交付部分正文。内容类型使用
MapperPrometheusContentType；宿主负责传输、访问边界、请求期限与写入失败，当前不自动安装HTTP或OTLP服务。
需要中立目录时，可对该source显式调用Neutral(DefaultMapperMetricsBridgeConfig())，
由原静态方法生成固定标签域，再用桥的Snapshot取得受检中立快照；
完整预算和gauge精度边界见[显式中立指标桥](../namapper-core/README.md#显式中立指标桥)。
