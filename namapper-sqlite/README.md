# namapper-sqlite

为显式准备的 SQLite 数据源提供强类型只读行与单列查询、受检JSON参数绑定与文本列解码、显式日期时间文本绑定与列解码、稳定枚举序号绑定与解码、受信运行期 SQL 构造、显式参数化集合、同一声明参数快照及集合/首行/标量JSON值与规范时间字段缓存、首行与标量缓存、显式事务内写返回、同步缓冲、静态与受信动态的只读行流、严格单列游标消费、独立或原事务内的单槽拥有型流与 mandatory 写命令，以及分别保留的逻辑调用、原生窗口及独立流统计、可选的有界慢执行与错误通知。导入 `nasa/namapper-sqlite`，包名 `namappersqlite`。client 固定原数据源实例和静态方法目录；组件执行的 SQL、结果复制、业务映射、消费回调、缓存与codec、影响量核对和同步日志都在原受管执行域内完成。映射、消费、执行或容量失败先撤销原借用资格，环境事务即使吞掉错误也不能提交先前写入。

## 来源与执行架构

应用先通过 [natx-sqlite](../natx-sqlite/README.md) 创建 owner 和 DataSource，再用 [namapper-core](../namapper-core/README.md) 建立静态 MapperMethodCatalog。`NewClient` 按值固定来源句柄与目录，核对每个方法的 driver 和 datasource；`NewQuery` 固定具体方法、结构 SQL、预算和同步解码器。构造 context 必须独立于任何受管 SQL 域。组件不创建池、不安装全局名称、不接管 owner，也不按同名新来源重绑旧 client。

使用napp显式移交已准备owner时，可在直接依赖该来源的原Prepare中调用
[`napp.BindSQLiteMapper`](../napp/README.md#sqlite强类型客户端接线)，由原应用资源提供Source，
ClientConfig.Source必须为空。目录及可选政策在宿主context之前冻结，接线与诊断实际完成后才交付client。
后续查询沿同一原Source保留完整执行、映射和收口责任，不按来源名称重绑，不自动创建来源或方法目录。

每次执行进入原 DataSource.WithExecution：先确定方法的事务资格，再在原连接上按固定读写声明执行受检 statement。Run、One、Optional 和 ForEach 等原生 statement 真实 finalize、完整结果复制到 Go 后才调用 Decode；Stream 每次真实 step 后复制当前行并同步解码、消费，回调和 defer 结束后才继续下一行。原 Source 调用、借用或嵌套事务责任持续覆盖映射、defer 和终态日志；等待超时不能证明宿主回调已经退出，也不提前归还其容量或文件权威。

| 方法 TxMode | 执行行为 |
| --- | --- |
| auto | 无环境事务时借用原池；有原同源环境事务时加入原连接，不隐式 BEGIN |
| mandatory | 只加入活跃的原同源环境事务；缺失时拒绝 |
| never | 仅允许独立调用；存在环境事务时拒绝 |

普通借用、另一个来源、同名新 owner、旧封闭 context 和其它后端的 SQL 域不能取得本方法的事务资格。资格、执行或解码失败保留原域失败，不通过独立连接继续；成功查询不提交外层事务。

拥有型流只接受静态stream方法。PrepareOwned声明独立调用，auto和never的Start均拒绝所有已有SQL域，mandatory不能使用该入口。PrepareJoinedOwned声明仅加入原环境事务，接受auto和mandatory、拒绝never，缺少事务时不独立执行。同步入口的事务传播仍按上表执行。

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
| ForEach | 完整原生结果预算通过后逐行映射并同步调用消费函数；不积累完整 T 集合，空结果合法 |
| Stream | 真实只读游标逐行复制、映射及同步消费，不积累完整原生或 T 集合；后续失败前可能已交付行，空结果合法 |

One 和 Optional 不验证唯一性，也不向 SQL 自动添加 LIMIT。底层仍完整消费全部原生结果并执行全部行数与字节预算检查；只需要首行时应在受信模板中明确 LIMIT。

## 受信运行期 SQL 构造

`NewDynamicQuery(ctx, client, DynamicQueryConfig[T])` 将同步 Build 固定到原方法与只读来源，返回同样支持
Run、One、Optional、ForEach 和 Stream 的 Query。配置保留 Method、Nodes、Options 和必填 Row Decode，另有
MaxArguments 与 `Build func(context.Context, []sqlite.SQLValue) ([]core.SQLNode, []sqlite.SQLValue, error)`。
Build 和 MaxArguments 在构造时固定；构造不调用 Build、不 prepare SQL。

Nodes 必须渲染为原目录 SQLTemplate，作为该方法的静态基线声明。实际每次 SQL 由 Build 交付，
不要求等于基线；基线文本不表示所有实际 SQL，也不决定运行期输入数量。MaxArguments 为 0 至 32766，
限制 Run 等入口的业务输入项数，Build 自行核对具体数量、类型与条件组合。有效输入先按原生类型与
累计字节政策检查，并复制 BLOB 和文本，再交付给 Build；Build 可以修改该私有副本。

Build 应由应用受信代码实现，SQLText 仅来自静态文本或白名单，业务值使用 SQLBind 或非空
SQLBindList，并按相同顺序交付实际 SQLValue。可用 `SQLTrim.ApplySQLite` 合成条件片段，例如
Prefix 为 `WHERE `、PrefixOverrides 为 `AND`/`OR`，按非 NULL 输入追加结构绑定及实际值；条件全空时
不输出 WHERE。组件不会判断任意请求文本是否受信，不能把用户 SQL 拼入 SQLText。

原 Source 先核对 auto/mandatory/never 及跨来源资格，才进入 Build。构造、全部 defer、最终结构渲染、
参数冻结、真实执行、完整结果核对、Decode、消费与终态日志共用原固定总期限及真实责任。
最终 SQL 的方言、字节与节点预算、绑定数和完整类型均须通过，SQL 与实际参数作为同一组冻结后才
进入原生 prepare；实际只读性继续由 authorizer 与 statement readonly 核对，不凭基线或 SQL 前缀授予。
Build 错误归 StagePlanning，明确框架输入拒绝归 StageArguments；尚未 prepare 不计原生执行尝试。
失败保留原事务拒绝，即使上层吞错也必须回滚；不自动重试构造或重放 SQL。

该入口提供显式受信构造，无模板字符串解析、Mapper 宏或动态写命令；
严格单列的同步动态游标使用NewDynamicScalarStreamQuery。
NewCachedQuery、NewCachedFirstQuery 和 NewCachedScalarQuery 拒绝动态查询，静态基线摘要不能代替
最终 SQL 的缓存身份。One 和 ForEach 仍遵守完整原生结果预算，构造者自行分配的业务对象内存不受
SQL 节点或结果字节预算约束；等待超时也不代表 Build 及其 defer 已退出。

`NewDynamicScalarQuery(ctx, client, DynamicScalarQueryConfig[T])` 将相同的受信Build接入普通query目录，
Decode显式接收SQLValue。构造纯冻结基线、输入上限、只读预算、Build及Decode；最终节点与实际绑定
必须来自同一次构造，基线的列数不能代替最终结果。它返回原Query[T]，支持Run集合、One必需首值、
Optional可缺失首值、完整缓冲后ForEach及同步Stream，不增加动态缓存、写返回或隐式Scanner。

缓冲行为与NewScalarQuery相同：先完整读取并结束原生语句，再按真实结果元数据检查精确一列，
通过后才调用Decode；零行的多列结果同样返回ErrScalarColumn及Mapping阶段。
One和Optional仅转换首行，完整结果仍受行数与字节预算约束，不自动添加LIMIT或验证唯一性。
SQL NULL是一行中的实际值，Decode可返回nil且Optional仍为present；没有行才是缺失，
One的ErrNotFound会保留原事务拒绝。普通query的Stream沿原逐行及部分交付合同，
需要首次step前严格列数门禁和独立流观察时使用NewDynamicScalarStreamQuery。
构造和转换的错误、异常、全部defer与日志都在原Source责任内等待真实结束，环境事务吞错也不能提交。

## 显式写返回查询

`NewReturningQuery(ctx, client, ReturningQueryConfig[T])` 为 INSERT、UPDATE 或 DELETE 的 RETURNING 结果
提供同步 typed 映射。目录仍声明 `Operation: "query"`，TxMode 必须为 mandatory；配置包含同目录模板的
Method/Nodes、完整 Options、MaxAffectedRows/MaxTotalChanges 两个正上限及必填 Row Decode。
Options 必须明确 Write=true，SQL 首词必须是 DML，不接受 WITH、EXPLAIN、前导注释或 DDL。
普通 NewQuery 和 NewScalarQuery 继续只读，不因模板带 RETURNING 取得写权限。

例如受信模板可为 `INSERT INTO records(name) VALUES(?) RETURNING id`，问号由 SQLBind 结构产生，
名称通过单独 Text SQLValue 绑定；Decode 显式从 Row.Value(0) 核对 Integer 后交付主键。
应用先创建原 Source.Transaction，再在其 context 上调用返回 Query 的 Run、One、Optional 或 ForEach；
没有原同源活跃事务时固定拒绝，不开启隐式事务或通过独立自动提交完成写入。

原生 SQL 必须完整消费、真实 finalize 并通过原身份和预算复验，再核对实际非只读、有返回列元数据，
以及本条 DirectChanges/Changes 各自的上限，之后才进入第一行 Decode 或消费。语句没有 RETURNING
时即使写入已执行也拒绝；零行 RETURNING 仍有列元数据，Optional 合法空不会误拒绝。
列结果、行数、字节数、双影响量、解码、消费、期限或同步收尾失败都先撤销原事务提交资格；
吞掉错误也不能提交本条及先前同事务写入，原事务仍须完成真实回滚。

One 缺行保留 ErrNotFound，Optional 区分空返回，ForEach 仍在全部原生结果缓冲后逐行映射与消费；
它们不缩小实际写入范围，也不跳过未映射原生行的完整结果预算。返回值来自本条真实 RETURNING，
不推断历史 last_insert_rowid；成功交付并不表示外层事务已经持久提交。写返回不访问共享集合缓存，
本入口不接管应用另行维护的缓存或自动执行外部缓存清理。

`NewReturningScalarQuery(ctx, client, ReturningScalarQueryConfig[T])` 提供相同写入权限与双影响量门禁，
把 Decode 明确为 `func(context.Context, sqlite.SQLValue) (T, error)`。完整返回元数据必须恰好一列，
包括没有返回行的结果；两列零行不能绕过 ErrScalarColumn。列数、完整原生结果与双影响量先通过，
再复制本行值并进入转换。NULL 值与 Optional 空行分别保留，BLOB 是独立副本，不做隐式 Scanner、
数值窄化或历史主键查询。单列 INSERT RETURNING id 可用 One 交付主键，仍须由原事务最终决定提交。

## 单列标量查询

`NewScalarQuery(ctx, client, ScalarQueryConfig[T])` 与 NewQuery 使用同一静态方法、结构节点、只读预算和事务资格。ScalarQueryConfig 的 Decode 类型为 `func(context.Context, sqlite.SQLValue) (T, error)`，必须非空；它接收一个显式值，不取得 Row 或原生句柄。声明仍为 `Operation: "query"`，实际列数要等原生 prepare 和完整结果消费后核定，构造不证明数据库 schema。

标量要求原生结果恰好一列，在进入任何值转换前核对元数据；即使查询零行，多列也返回 ErrScalarColumn 并保留原活跃域失败。转换仍在原执行回调中进行，失败、超期或异常沿用同一撤权与真实收尾，不通过隐式 Scanner、数字缩窄或字符串转换猜测 T。

构造返回普通 `*Query[T]`：Run 映射全部单列行，One 读取必需首值，Optional 区分有行与缺行，ForEach 在完整原生缓冲后同步逐值消费。单列不表示唯一行；One/Optional 不验证唯一性。NULL 是 `SQLValue.Kind == sqlite.Null` 的真实列值，可以同时有 `present == true`；缺失行才令 Optional 的 present 为 false。BLOB 交付独立副本，空 BLOB 不成为 NULL；有限实数、带 NUL 的合法 UTF8 文本与完整 int64 原值由 SQLite 显式类型保留，是否接受或转换由业务 Decode 决定。

## 参数、行令牌与预算

SQL 使用 RenderSQLite 支持的基础 SQLNode，绑定值只接受有序 SQLValue：NULL、整数、有限实数、UTF8 文本及 BLOB。参数数量必须等于渲染后的绑定数；没有宿主 Scanner、隐式字符串转换或任意 SQL 拼接。参数对象图在调用期间必须稳定。参数验证在受管回调内完成，非法参数可能已经取得借用，但不会执行 SQL。

Row 仅在本次 Decode 返回之前有效。Columns 交付独立列名切片，Value 按零基位置读取带类型值，每次 BLOB 读取重新复制，空 BLOB 与 NULL 分开表达。Decode 至少读取一个 Value；只访问列名或返回常量不能作为有效行映射。越界或取消首错不能被解码器吞掉后交付成功；返回后旧 Row 的 Columns 和 Value 固定拒绝，也不能影响下一行。解码器应显式核对 Kind，业务类型和字段组合由应用定义。

Options 必须为完整合法的 StatementOptions，建议从 DefaultStatementOptions 开始设置。普通 NewQuery/NewScalarQuery 的 Write 必须为 false，实际只读性还由原生 authorizer 和 statement readonly 检查；写命令与显式 RETURNING 构造器必须声明 Write=true，写返回还要求 mandatory 和双影响量门禁。

Timeout 从每次方法调用开始固定，取请求、来源和方法期限的更早值，覆盖取池、SQL、映射及同步收尾，不按行续期。MaxRows、MaxBytes 等原生限制针对完整 SQL 结果；任意业务类型 T、Decode 闭包及其自行分配的对象内存由应用负责，这些原生预算不构成业务对象大小上限。Decode 必须同步完成并响应 context，组件不会启动后台解码任务制造已退出的假象。

## 显式日期时间文本参数

三个入口只接收标准time.Time并返回sqlite.SQLValue Text，不执行SQL、读取来源或取得事务权限。
后续声明仍独立核对输入字节、绑定数量、只读性、结果和原Source资格。

| 入口 | 参数语义与文本 |
| --- | --- |
| TimestampMicrosSQLValue | 移除单调时钟、转UTC并向下截断至微秒；规范年份1000至9999，RFC3339偏移固定+00:00 |
| CalendarDateSQLValue | 保留输入自身年月日，年份1000至9999；YYYY-MM-DD，不先转UTC |
| ClockTimeMicrosSQLValue | 保留输入自身时分秒并截断至微秒；HH:MM:SS，忽略日期和偏移，不表示持续时长 |

时间戳和钟面的小数采用零、三或六位；纳秒尾部不参与实际SQL值。
时间戳先转UTC再核对年份，原日期合法但UTC跨出边界时仍拒绝；日历日期不受该转换影响。
零time.Time不表示SQL NULL：日期与时间戳因年份越界拒绝，钟面时间仍为00:00:00；
SQL NULL须显式使用sqlite.SQLValue的Null类型。

这些规范文本沿用Core显式时间参数的业务语义，并与SQLx chrono对应的微秒值文本一致。
不提供任意日期字符串解析、数值epoch或Julian转换、闰秒、无偏移日期时间的隐式解释及时间列隐式解码。
缓存配置仍将产物声明为CacheSQLText，身份按最终文本字符串计算；
SQLite CachedQuery的参数类型集合不因此扩大，不能与其它驱动的时间类型摘要混用。
SQLite保留文本比较规则，应用须为同一列选择一致的表示和比较方式。

`NewTimestampMicrosDecoder(column)`、`NewCalendarDateDecoder(column)`和
`NewClockTimeMicrosDecoder(column)`固定非负零基列位置，返回可直接用于QueryConfig或StreamQueryConfig.Decode的
同步函数。只接受上述绑定入口生成的规范Text：先核对固定长度，再解析并与同一绑定政策的文本逐字节比较。
成功分别得到UTC瞬间、原年月日的UTC零时和锚定UTC公历0年1月1日的钟面值；
钟面值的日期没有业务含义，不应作为时间瞬间比较。

SQL NULL、整数或实数epoch、Julian数、BLOB、越界日期及其它文本表示返回固定ErrTemporalColumn，
业务需要可空值时应先显式检查Row.Value的Null类型。行越界、失效或原读取错误保持原原因，
解析错误不带存储原文；Mapper仍按Mapping阶段保留原Source失败和环境事务拒绝。
普通缓冲、同步游标及独立或原事务内的拥有型流共用这些解码器，不改变各自期限、实际关闭及部分交付合同。

这些入口限定规范表示，接受范围小于SQLx chrono的通用解码：Z、非零偏移、九位小数、
可省略的全零小数或1000年前的日期即使可被其它解码器读取，也不会在此静默规范化。
已有其它存储表示须由业务显式转换，不按列声明猜测格式或迁移数据。

## 受检JSON文本列解码

写入或查询条件需要JSON参数时，先用Core的标量、列表或对象CacheArg构造器冻结受检JSON树，
再用core.NewCacheSQLJSONValue生成显式值，`JSONSQLValue(value)`返回SQLite SQLValue.Text。
函数经原Core显式JSON绑定合同取得同源文本，不重复调用宿主Marshal或执行SQL；零值句柄拒绝。
JSON null绑定为文本`null`，SQL NULL仍须另用SQLValue的Null声明。原JSON字节、深度与节点额度
以及后续statement的累计输入预算都继续生效，文本内容不会进入结构SQL或取得写权限。

该函数不扩张CachedQueryConfig.Parameters支持的类型，JSON文本参数使用CacheSQLText。
其缓存身份为JSON文本字符串的身份，不能与Rust Json<T>的JSON值摘要直接混用；
普通文本、JSON对象与SQL NULL各自保持明确合同，不自动重解释历史缓存或调用宿主转换。
需要按JSON值派生字段时，使用下述独立BoundCachedQuery参数快照入口。

`NewJSONDecoder[T](column, core.JSONCacheCodecConfig)`纯内存冻结非负列位置和JSON的正字节、深度及
节点预算，返回可直接赋给QueryConfig.Decode的同步函数。宿主UnmarshalJSON在原Mapper解码范围内
执行，其panic、Goexit及全部defer沿原调用栈和Source实际责任；拥有型流同样通过Next任务收据等待，
不会因取消而提前归还尚未退出的宿主责任。配置不安装缓存或重新创建SQL资格。

只接受SQLite Text，SQL NULL、Integer、Real和BLOB返回ErrJSONColumn；Text中的JSON null与SQL NULL
分别处理，前者按Go目标类型的JSON映射解码。原Row.Value的封闭、列及读取首错保持，目标列超MaxBytes
先于额外文本复制拒绝，来源及statement的累计结果额度仍独立生效。字节、深度或节点超量不进入宿主
类型方法。任何解码失败不交付部分T，原事务吞错仍保留失败并回滚先前写入。

解码复用Core严格JSON合同：完整单值、有效UTF8、成对surrogate、唯一对象成员及有界形状；重复成员
直接拒绝，而Rust serde默认对象会保留后值。Go目标字段、数值及自定义Unmarshal语义由Go类型声明
决定，不推断与任意Rust DTO相同，也不自动执行必填字段或业务schema校验。返回原因沿原codec固定壳
保留，映射观察不通过宿主错误方法推断类别或展开正文。

## 稳定枚举绑定与解码

整数业务枚举可通过[Core稳定枚举映射](../namapper-core/README.md#稳定枚举序号)声明与数据库共同保存的
有符号32位Ordinal。Go常量数值与Ordinal分别表达业务状态和持久编码，不能互相代替。
`EnumSQLValue(mapping, value)`只把已声明的业务值转换为明确的SQLite Integer参数；未知值或无效
映射拒绝，函数不执行SQL或调用业务转换方法。

`NewEnumDecoder(mapping, column)`返回可直接赋给QueryConfig.Decode的同步函数，冻结原映射及
非负列位置。公开映射重赋不改变已有解码器；实际列存在性由Row.Value核对，封闭、越界和行首错
保留原原因。成功必须为Integer存储类型、完整落在有符号32位范围且属于已声明序号，随后才还原T。
NULL、Real、Text、BLOB、超范围整数和未知序号均拒绝，不按字符串、浮点或截断后的值猜测状态。

```go
decode, err := mapper.NewEnumDecoder(states, 0)
if err != nil {
    return err
}
binding, err := mapper.EnumSQLValue(states, OrderState(73))
if err != nil {
    return err
}
```

解码器沿原Source、Row和方法预算运行，可用于缓冲查询、同步消费及静态拥有型流；实际读取失败
仍是映射失败，原事务即使吞错也不能提交先前写入。数据库使用同一个映射不自动改变JSON编码，
枚举缓存也须显式采用相同Ordinal。可用core.NewEnumListJSONCacheCodec生成CachedQueryConfig.Codec，
集合及零或一项首行共享整数数组合同，并继续使用原缓存形状封套；普通JSON codec按Go值编码，
不会自动查找枚举映射或迁移历史数据。

## 集合缓存与来源隔离

`NewCachedQuery(ctx, query, CachedQueryConfig[T])` 把现有 `Query[T]` 绑定为只缓存 `Run` 的集合声明。
query须为auto或never、普通静态只读行查询；mandatory、动态、标量和写返回声明拒绝。
构造时冻结原query/cache/codec/目录、参数合同、可选TTL和后缀，不执行SQL、缓存或宿主codec。

| 配置项 | 合同 |
| --- | --- |
| Cache | 显式 core.SingleFlightMapperL2Cache，nil 时绑定当前[应用默认 L2](../napp/README.md#mapper-默认-redis-l2) |
| Codec | 显式core.CacheCodec[[]T]，核对完整输入输出预算；元素对象图的独立性与并发安全由宿主codec负责 |
| Catalog、Namespace | 原MapperCacheCatalog中HasCachedQuery为true的完整静态域；名称须为`sqlite:原来源名:业务授权域`，业务域非空 |
| Parameters | 按原SQL顺序声明Int64、Float64、Text或Bytes及Nullable，最多4096项；不支持隐式Bool、无符号、时间、JSON或宿主转换 |
| TTLMillis | nil交给原后端解释，非nil固定入口副本；实际TTL仍遵守后端政策 |
| CacheErrors | 默认MapperCacheErrorsStrict；显式MapperCacheErrorsBypass只允许已识别后端或codec错误的有限旁路 |
| HashKeySuffix | 可选受检位置模板，如`{p0}`；只读同一次规范SQL参数，不另收缓存参数，不自动加入未引用位置，调用者须保证授权域和全部结果差异由字段区分 |

`cached.Run(ctx, []sqlite.SQLValue{...})` 与普通查询采用相同显式SQLValue。
先完整核对Native类型材料，再从同一规范快照形成实际绑定和最终SQL字段；nil Blob仍是非nil空Blob，
与SQL NULL摘要不同。Namespace叠加原owner的随机隔离名，同名来源重开或进程重启不会读取旧owner共享值。
随机身份不足时只旁路缓存；来源关闭、旧凭证、错源和never事务拒绝先于缓存访问。

每次缓存路径仍取得原连接，在原Source.WithExecution内同步执行；先用实际CheckReadOnly完整编译、绑定、
核对权限与列预算，禁止以SQL首字或后端命中跳过资格。该检查不执行VM表达式，不证明完整结果成功，
也不计为业务原生尝试。有同源环境事务时直接执行原SQL，不读写共享缓存，保留未提交视图与回滚责任。

封套包含资格前的保守隔离代际、实际完整原生行数、MaterializedBytes及列数，再附宿主编码。
首读与字段许可后的复读都会校验候选；codec前后及最后宿主诊断后复验同owner、同代际、writer为零及未永久旁路。
旧代际作为miss，codec期间跨越写窗口则只执行本次尚未开始的一次SQL；诊断后的最后复验失效返回
ErrCacheGenerationChanged，不能用旧命中完成交付。已执行SQL的回填始终携带原代际，晚到填充不能冒充新代际，
本次仍可返回其真实完整SQL结果，不重复查询。复验只描述各检查时刻，不提供与未来写入原子隔离的事务快照。
只覆盖原Source管理的写入；绕过原owner的外部writer不在一致性保证内。

命中先核对完整原生行数、逻辑字节与本次列数，再进入codec；小编码不能绕过更紧MaxRows或MaxBytes。
集合Run解码长度须与完整行数相符。空集合合法并可缓存，损坏材料与预算拒绝不冒充缺失。
历史codec只在完整受检后按相同事实回写；Put不保证与并发清理或更新的全局顺序，后续仍以代际校验。

严格政策原样保留缓存或codec失败。显式旁路可在读或解码失败、尚未启动SQL时执行一次原查询；
完整SQL后的编码或写回失败只能交付本次原值。SQL、来源、TTL、L2准入和值容量或原生结果门禁不能旁路；
codec自身字节限额属于相应编码或解码失败。
取消与异常不重试。全部后端、映射、codec及其defer由原Source等待，Close等待超时不代表它们已退出。
阶段用StageCacheLoad/Encode/Decode/Rewrite/Result/Stale区分，默认错误格式化不展开材料；
固定有界cache_bypassed WARN与cache_recovered INFO不记录SQL、字段、Namespace、payload或任意错误正文。
组件不接管缓存后端关闭，不自动删除外部缓存，不提供流缓存或跨进程写入协调。

### 同一规范参数快照与JSON值字段

`NewBoundCachedQuery(ctx, query, CachedQueryConfig[T])`为原静态只读集合提供显式参数快照入口。
原auto/never来源、cache/codec、业务目录、TTL、错误政策、结果封套及来源代际门禁继续生效；
Parameters支持原Int64/Float64/Text/Bytes、显式CacheSQLJSON及CacheSQLTimestampMicros、
CacheSQLCalendarDate、CacheSQLClockTimeMicros；JSON不允许Nullable，三种日期时间可显式允许SQL NULL。
动态、mandatory、写返回、专用stream及NewScalarQuery建立的形状拒绝。该类型提供集合Run，不改变原
NewCachedQuery、NewCachedFirstQuery或NewCachedScalarQuery的原参数类型集合。

先调用`bound.PrepareArguments([]any{jsonValue, int64(id)})`，参数顺序按原Parameters填写。
JSON值须来自Core.NewCacheSQLJSONValue，日期时间值只接受标准time.Time，基础值沿Core规范绑定类型处理；不接受从Text猜测JSON或日期时间，
也不执行Valuer、Marshal或其它宿主转换。枚举参数须先按业务映射取稳定Ordinal，不自动识别Go常量。
完整数量、类型、可空性及累计JSON预算先通过才交付Core.CacheSQLArguments，参数计划只保留不可变
数据，不占连接、Source借用或后台任务；应用负责限制持续保留的计划数量及总内存。

随后调用`bound.Run(ctx, plan)`。方法从Run开始固定总预算，先通过原Source及事务资格，再验证
计划来自本入口的原绑定声明；nil、零值或另一查询声明的计划均拒绝，即使类型、正文或摘要相同。
原计划及原查询的值副本仍保持身份，Run入场复制参数句柄，宿主context重赋公开句柄不能切换本次执行。
空参数查询也须用PrepareArguments(nil)交付原计划。计划可被并发复用，每次Run仍受原池和来源容量约束。

实际SQL值与字段从同一原Core快照共同取得：JSON绑定为规范Text，默认字段按JSON值摘要派生，
无需第二次宿主序列化或重新解析SQL文本。这个字段派生与原Rust JSON值合同相同；缓存仍沿本owner
隔离名及原结果形状/代际封套，不能据字段相同混用其它格式或其它owner的数据。
HashKeySuffix仍只展开显式引用的位置，JSON对象或数组不能作为标量后缀，未引用参数不会自动加入。

三种日期时间声明共用原Core规范值及摘要：时间戳转UTC并截断微秒，日历日期保留输入年月日，
钟面时间保留输入时分秒并截断微秒。日期和时间戳的规范年份须为1000至9999；
钟面忽略日期年份。Nullable位置的nil产生SQL NULL，不把零time.Time当成NULL。
实际SQLite参数采用对应显式日期时间绑定入口的Text，时间戳偏移为+00:00；
缓存字段和显式后缀继续采用Core的原时间身份，UTC时间戳为Z，不从SQL文本重新解析或另取身份。
日历日期与时间戳都由Core交付time.Time，适配器按原冻结Parameters区分，不能按零时或偏移猜测。
这些字段派生与原Rust chrono规范值一致，Text字符串声明与时间戳声明仍是不同身份，不能混用。

在原同源环境事务内Run仍使用原连接视图并旁路共享缓存；来源、计划或SQL失败不能被缓存错误绕过
政策恢复为成功，吞掉失败也不能提交先前写入。取消、映射、codec和同步日志继续等待真实退出，
快照身份验证不授予Source、写入、事务或之后请求的执行权，也不保证来源仍健康。

受检参数还可使用`NewBoundCachedFirstQuery(ctx, query, config)`与
`NewBoundCachedScalarQuery(ctx, query, config)`。两者提供本入口的PrepareArguments及One/Optional，
允许相同的显式JSON及日期时间参数；参数计划须分别从各自入口准备，另一形状的计划即使内容相同也拒绝。
首行构造接普通行Query，标量构造只接NewScalarQuery建立的Query，实际SQL须恰好一列，零行也复验。
两种包装保持独立Go底层结构，不能通过直接类型转换互换合同。

两者只映射首行而仍先完整读取有界Native结果；结果封套保留完整行数与逻辑字节，命中时也先核对
本次完整结果预算再调用零或一项集合codec，不因只返回一项绕过容量。first/scalar字段前缀和形状
各自隔离，不与集合混用。One缺失返回ErrNotFound并保留原事务失败，Optional缺失为零值/false/nil；
SQL NULL或Go零值结果行仍为存在。缺失不写负缓存，不验证行唯一性，真实Source/Host/codec/defer
及日志责任沿相同执行路径等待。

### 首行与标量缓存

`NewCachedFirstQuery(ctx, query, config)` 接受普通只读Query，`NewCachedScalarQuery(ctx, scalarQuery, config)`
只接受NewScalarQuery建立的严格单列声明；配置复用CachedQueryConfig，均提供One与Optional，参数仍是显式SQLValue。
只映射首行，不验证唯一性，不自动添加LIMIT。底层仍完整消费全部原生行、核对MaxRows/MaxBytes并真实finalize。
首行与标量codec使用零或一项的集合类型，但有行编码必须恰好一项；封套保留的是完整Native行数与逻辑字节，
不能用单项业务编码绕过较紧结果预算。标量实际一列门禁先于空行和缓存读取，零行多列同样拒绝。

One必需首值，缺行返回ErrNotFound；在原Source内先撤销权限再进入上层同步诊断，忽略错误也不能提交原事务。
Optional缺行是正常零值、false、nil；有行且值本身为零或nil仍为true，包括NULL标量。
两种首行入口的真实缺失都不写负缓存，codec不收到缺行编码，等待者必须自行确认缺失。
集合Run的空集合缓存合同保持。事务内仍直接原SQL，One/Optional的缺失与回滚语义不变。

集合字段保持原SQL与参数派生形式；首行和标量分别增加固定`first:`与`scalar:`前缀，封套同步区分结果形状。
同一SQL和业务Namespace不会在三种形状间互读不兼容结果。业务授权域和显式后缀仍须完整区分所有影响结果的参数，
相同形状内的不同业务codec也须使用各自明确的业务域。

### 缓存事件与独立指标

`client.CacheEvents()` 返回原方法目录的独立只读Reader，`Snapshot()` 按原目录顺序交付十二类uint64事件与饱和事实。
每方法内部自洽，跨方法不是同一时刻的原子视图；溢出饱和不回绕。读者只持原目录和计数，
来源关闭、同名新owner或公开client重赋不改变历史，也不恢复SQL或缓存操作权限。

| 事件 | 记录边界 |
| --- | --- |
| bypass | 事务、来源隔离条件或代际变化选择原SQL，以及显式缓存错误旁路决策；不代表后续SQL成功 |
| hit、hit_after_wait | Core正常交付首读或等待后候选；后续解码、代际或Source最终门禁仍可能拒绝 |
| miss、load | 实际进入本次Core同步loader，包含其后SQL、映射或编码失败；直接旁路SQL不计为该loader |
| load_error | Core合并读取/加载入口返回失败或异常，按报告保留阶段；原业务必需未命中不算缓存失败 |
| put | 合并入口确认Loaded或历史格式Put完整成功，不证明Source最终交付或事务提交 |
| hash_key_error | 同源字段摘要或显式后缀生成失败；普通类型与数量拒绝不冒充摘要失败 |
| get_error、put_error | 正常错误报告明确处于Read或Write，历史Put另记录其错误或异常；不推断后端未生效 |
| decode_error、encode_error | 本地codec返回失败或异常；decode还包括封套、完整Native预算和交付形状拒绝 |

事件可以共存。一次命中后显式解码旁路可以同时记hit/decode_error/bypass；SQL已完整但编码失败可同时记
miss/load/encode_error/load_error。首行真实缺失记miss/load且不记put或load_error；事务默认旁路只记bypass。
合并入口异常没有交付正常阶段报告时，只记已明确发生的本地阶段和load_error，不猜测后端阶段。
这些是适配器决策与API完成事实，不能求和当作调用数、后端网络请求、实际SQL尝试或成功交付数。

`client.CacheMetrics(core.MapperMetricsLimits{MaxSeries: ...})` 复用该原Reader，完整预留每方法十三条系列：
`namapper_cache_events_total` 为十二事件counter，`namapper_cache_events_saturated` 为饱和gauge。
固定标签只含method/driver/datasource/operation/event，不包含SQL、业务Namespace、字段、文件路径、payload或错误正文。
没有缓存调用的普通方法保留零事件，空目录无样本；不足预算整体拒绝，不省略零值方法或事件。

指标源提供Snapshot、WorstCaseSeries及有独立字节预算的Prometheus，取消或超限不交付部分正文。
`Neutral(core.DefaultMapperMetricsBridgeConfig())` 显式绑定中立目录和固定域，再通过桥Snapshot及中立Prometheus导出；
两种出口保留原uint64 counter。原逻辑三族与Native八族独立，不以缓存事件伪造它们的采样。
宿主负责出口与采集时机，本组件不安装HTTP、全局指标目录或后台采集任务。

## 失败、日志与能力边界

执行失败以 QueryError 表达固定摘要与 FailureStage，不默认展开 SQL、参数、路径或宿主错误。业务可显式通过 errors.Is/As 识别 ErrQueryFailed、ErrNotFound、原来源错误、取消或解码原因；原错误链可能包含敏感材料，框架日志不遍历宿主 Error、Is 或 Unwrap。panic 和 Goexit 沿原调用栈退出，先封闭行令牌、保留失败，再由原执行域完成真实收尾。查询不自动重试。

QueryError.NativeFailure() 与 CommandError.NativeFailure() 纯读取本条原生报告保留的 NativeFailure{Code,Class}，
无需遍历宿主错误链。Class 是有限的 none/statement/constraint/busy/authority/interrupted/storage/capacity/
bindings/schema/protocol/other；按SQLite主码分类，完整Code仍保留实际数值。一般ERROR只称statement，
INTERRUPT只称interrupted，不从中断码推断用户取消。nil错误或没有明确码返回零，映射、消费、参数和影响量失败
不能据此伪造原生失败；零不证明成功或未尝试。Stage、原错误引用、取消与事务回滚语义分别保留，
该证据不授予重试或提交资格，默认Error/GoString/LogValue继续固定摘要。

组件借用 `nalog.For("namapper-sqlite")`，不初始化或关闭全局日志。来源/查询绑定与后续恢复为 INFO，普通成功和取消为 DEBUG，参数、未命中及期限为有界 WARN，执行、映射和异常为有界 ERROR；来源门禁和最终交付失败由原 natx-sqlite 执行域记录，Mapper 不在其责任归还后追加日志。固定门禁保留抑制数，不按请求参数建立日志状态。日志只使用原来源数字身份、静态方法槽、固定阶段及行数，不记录 SQL 或解码材料。
query_rejected 和 command_rejected 额外带 native_failure_code/native_failure_class，直接取本条原生报告，
没有明确码时固定为0/none。字段不改写阶段、级别或原门禁，不从宿主错误正文或错误链提取分类。

### 原生慢窗口日志

ClientConfig.NativeSlowLog 可指定 NativeSlowLogConfig；nil 使用 DefaultNativeSlowLogConfig()，
默认 Enabled=true、IntervalMilliseconds=30000。间隔合法1至86400000毫秒，停用配置也必须完整有效；
需要停用时从默认配置设置 Enabled=false，慢计数及业务执行仍按原阈值继续。
日志阈值直接来自原 NativeSlowThresholds，与原生观察共用同一份启动冻结值，不按请求覆盖。

每个原静态方法独立限频，真实慢窗口输出 WARN，期间重复慢窗口只保留抑制数。
后续真实快窗口输出一次恢复 INFO，带走未报告抑制数并结束该窗口；参数、资格或取池拒绝没有原生报告，
不能据此伪造恢复。没有恢复证据的终止窗口可由 NativeSlowLogReader 读取当前抑制事实。

诊断只使用本次 sqlite.StatementReport.NativeDuration，覆盖原生 prepare 到实际清理，
不使用整个逻辑调用耗时；Stream中尚未finalize的解码与消费等待属于实际原生窗口，外层日志不计入。许可先于锁外日志，所有诊断在原 Source 回调或其 defer 内完成；
已知失败先 Reject，日志异常展开也保留原事务失败及真实关闭责任，单次标记防止同一报告重复消耗许可。
日志只含固定 source_id、method_slot、query/command 类别、duration_ns、slow_threshold_ms、suppressed 与序号，
没有 SQL 输出开关，不记录模板、参数、路径、宿主错误或 panic 材料。

`client.NativeSlowLogs()` 返回当前完整门禁快照；`client.NativeSlowLogReader()` 可独立保留只读历史，
Snapshot() 提供每方法静态启用/间隔/阈值、Active、PendingSuppressed 和 Sequence。
快照不含 Source 或输出权限，来源关闭和公开 client 重赋值不改变原读者，读取本身不产生恢复。
许可和序号不证明日志实际写入或业务已提交；本入口不启动后台扫描、补发队列或通知发送。

### 可选原生窗口通知

`ClientConfig.AlertPolicy` 可显式绑定 [core.MapperAlertPolicy](../namapper-core/README.md)；nil不通知。
政策必须属于同一原 Catalog，完整慢阈值必须与 NativeSlowThresholds 相同，缺省均为1000毫秒；
空目录也核对身份。构造先复制政策和阈值，再进入宿主 context；之后改写公开句柄不会重绑旧client。
显式复用同一政策会共享原方法的冷却和累计，不按请求或原生数值码创建新窗口。

只有本条业务SQL实际进入prepare并保留单次原生终态，才会尝试通知。时长严格使用 NativeDuration，
不包含取池及外层日志；缓冲查询的映射和消费在窗口外，Stream的同步解码与消费在实际游标窗口内。原生OK仍是OK，即使随后窗口外映射、消费、影响量或交付失败；
零失败码的原生Error仍映射database，不把零码解释为成功。原生Cancelled和Panic使用同一终态，
不从INTERRUPT码推断用户取消。原生Error按固定证据映射：约束constraint、权限configuration、
存储io、绑定invalid_argument、schema与protocol保持同名、容量或未知other，其余database。
这些类别不授予重试或提交资格，参数、资格或池拒绝没有原生窗口时不触发数据库通知。

原回调在已知失败先撤权后，先调用政策的TryNotify，再进行可能阻塞或异常的日志；异常展开也只处理同次窗口一次。
已启用且接线的执行错误优先于慢通知，错误被冷却或队列拒绝后不回退再发一条慢通知。
取消和Panic不选执行错误通知，但真实窗口达到阈值时仍可选慢通知。默认规则停用且不含SQL；
只有显式IncludeSQL允许原目录prepared模板按政策预算进入消息，绑定参数、路径和原始错误始终不进入通知。

TryNotify只尝试 [nanotify-core](../nanotify-core/README.md) 的固定有界队列，不等待消费者、执行渠道或创建后台任务。
满、停止、未安装default、冷却和构造拒绝只记录通知事实，不改变SQL结果；入队不表示最终送达或事务提交。
`client.Alerts()`返回独立政策快照及是否配置，保留匹配、许可、抑制及各类入队结果；
未配置时为nil/false，来源关闭后仍可读。队列消费、投递预算与关闭由宿主负责。

当前提供静态与受信动态只读查询、首行与标量查询、显式参数化集合、首行与标量缓存、同步缓冲、真实只读游标消费和静态拥有型流、事务内写命令与 RETURNING、独立的原生窗口、逻辑及专用流统计、有界 Prometheus 与中立指标出口及可选原生窗口通知。静态节点须匹配原目录模板，NewDynamicQuery 固定受信 Build 并核对每次最终结构 SQL 与绑定。不提供条件模板字符串解析、SQL foreach DSL、Mapper 宏或自动应用装配。原 DataSource 的事务、存储压力、维护、备份和关闭合同仍由 natx-sqlite 管理；Identity 只是历史来源身份，不恢复关闭后的权限。

## 同步只读游标消费

`query.Stream(ctx, args, consume)` 复用 Query 的原来源、静态绑定或动态 Build、预算、同步 Decode 和
auto/mandatory/never 资格。consume 为必填的 `func(context.Context, T) error`，零行也不能省略。
支持 NewQuery、NewDynamicQuery 和 NewScalarQuery；RETURNING 写形态拒绝，写入影响量必须完整
成立后才能交付的合同不能用于先交付行的流。该入口直接使用原连接 StreamObserved，不访问共享缓存。

真实游标每次只复制当前行，累计元数据、行结构及载荷通过预算后才 Decode，不保留完整原生集合或
额外 T 集合。Decode 通过同一个 Row 接口按需读取当前 Go 值；Value 仍显式核对类型并复制 BLOB。
解码至少读取一列，访问首错不能吞；Decode 及其 defer 退出后立即封闭 Row，再交付独立 T 给 consume。
消费完成及其 defer 真实退出后才 step 下一行，旧 Row 不能读取后行或通过消费者重新取得权限。
标量在第一行解码前核对列数，零行成功后也核对真实元数据，空多列查询不能绕过单列声明。

MaxRows 和 MaxBytes 按同一 SQL 的完整累计结果核对，不按行重置；当前行不完整或超限就不交付。
后续行的 SQL、容量或映射失败前，之前的行可能已被消费并产生外部副作用。流失败不撤回这些副作用，
不重试或重放 SQL，原事务吞错也不能提交先前写入。若业务要求所有原生结果预算先通过再进入第一行
消费，可使用 ForEach；它保留完整原生缓冲。T、消费者自行保存的值和业务分配仍由应用限制。

方法总 Timeout 从调用开始固定，覆盖动态构造、取池、prepare、逐行解码与消费、全部 defer、
finalize 和同步日志，不因下一行续期。收到的标准 context 保留原 SQL 域并响应取消、期限与连接停止。
原生 statement 在消费及其 defer 退出前保持真实占用，同一原环境事务中不得重入其它 SQL；
已经有事务连接独占窗口时仍按原门禁拒绝。Source.Close 等待超时不提前释放游标、池容量或文件权威。

QueryError 保留 StageMapping、StageConsumer 或后续 StageStatement 的原失败阶段和业务错误，
不从宿主错误方法推断 SQLite 故障。Stream 的 NativeDuration、Open 和慢计数包含游标尚未 finalize
时的解码、消费与 defer 等待；回调错误也属于该原生窗口的失败，但没有实际 SQLite 返回码时保持
native_failure_code=0，不能据窗口失败推断引擎故障。完整成功时 Native.Rows 为实际消费完的原生行数，
失败前部分交付不充当完整成功行数。逻辑窗口继续覆盖原 Source 终态日志，不提供独立消费者空闲指标。
来源的 StreamIdleTimeout 从每行复制完成起限制解码与消费，下一行取得新窗口，但方法总期限不续期。
取消只撤销行访问资格；不终止尚未退出的宿主代码，不提前 finalize 或归还文件。
当前入口同步完成，不交付异步拥有型 iterator 或提前成功停止。

## 独立流方法与观察

`NewStreamQuery(ctx, client, StreamQueryConfig[T])` 将静态只读模板、必填 Row Decode 和原来源绑定为
专用流声明。配置字段与 QueryConfig 相同，目录必须明确 `Operation: "stream"`，Options.Write=false，
TxMode 仍按 auto/mandatory/never 核对。普通 NewQuery 只接受 query 方法，两个身份不能互换；
静态专用流不提供缓存、动态 Build、写返回或连接控制权；同步动态流使用独立的受信构造入口。

`stream.Run(ctx, args, consume)` 返回 `(StreamResult, error)`。Rows 记录已经进入消费者的业务行，
即使该次消费失败也保留该行；Exhausted 仅在完整 EOF 和最终来源复验均成功时为 true。
消费失败、后续 SQL 失败或取消不撤回之前的外部副作用，原事务仍保留失败资格并完成真实回滚。
该入口使用相同的逐行原生累计预算、封闭 Row、消费期限及实际退出责任。

`client.Streams()` 或固定的 `client.StreamReader().Snapshot()` 只返回原目录 stream 方法的
core.MapperStreamSnapshot，普通 query 方法不产生流占位或补计；读者不授予 SQL 或观察登记权限，
来源关闭或公开 client 重赋值后仍可读取原历史。StreamStatistics 另记录观察未登记的 Skipped 及饱和事实。
观察不可用时在同一来源责任内记录有限 WARN 与恢复 INFO，实际 SQL 继续按原裁决执行。

流窗口从取得原连接且参数和 statement 完整成立后开始，到真实游标 finalize 与同步原生收尾结束，
不包含取池等待。TimeToFirstRow 在首个完整映射值进入消费者时记录，空结果没有首行样本。
Rows 在终态累计已经进入消费者的部分行；Open 保留到该流正文及消费者全部 defer 实际退出。
Completed 分别记录完整、停止、错误、取消与 panic；当前同步入口不提供成功提前停止。
用户解码或消费错误保留错误分类，不因随后来源保护产生的取消而降级；已知原生期限或取消另行计数。

Lifetime 等于 Active 与 Consumer 之和，Consumer 仅包含用户消费函数及其 defer，Decode 属于 Active。
三组时长分别对应成功、错误与取消，生命周期桶使用 core.MapperStreamLifetimeBounds；首行使用
core.MapperCallLatencyBounds。慢判定只使用 Active，阈值取构造时冻结的 NativeSlowThresholds 数值。
原 NativeDuration 仍包含解码和消费占用，两个慢计数分别保留，不能互换。
流 Open 为零不证明外层事务已提交，也不证明外层 Source 日志及文件关闭已经完成；真实关闭仍等待原 owner。
`client.StreamMetrics(core.DefaultMapperMetricsLimits())` 绑定同一原流历史，返回
core.MapperStreamMetricsSource，提供 Snapshot、Descriptors、WorstCaseSeries、Prometheus 和显式 Neutral 桥。
每个stream方法十八个结构样本、完整176条序列；预算不足整份拒绝，普通query方法不贡献样本。
八个指标族包含流终态、首行、生命周期、活跃、消费、在途及原部分行和慢计数，名称和标签沿用
[Core流指标合同](../namapper-core/README.md#有界结构化指标源)。来源关闭后仍可读取历史，
导出不取得连接、安装HTTP路由或创建采集任务。取消或字节预算不足不交付前缀；
中立counter保留uint64，gauge超过2^53返回core.ErrMapperMetricPrecision，避免舍入。
逻辑与原生指标出口各自保留原事实；同一原方法的重叠指标族由宿主选择一个出口，避免重复注册。

## 受信动态流方法

`NewDynamicStreamQuery(ctx, client, DynamicStreamQueryConfig[T])` 将受信运行期Build绑定到原stream方法目录，
配置与DynamicQueryConfig相同，基线Nodes仍须精确匹配原SQLTemplate，Options只读，MaxArguments限制业务输入。
它返回StreamQuery[T]并以Run同步映射和消费真实游标，不解析模板字符串或根据输入猜测SQL类型。
最终SQL只能由受信结构节点渲染，实际值必须单独绑定且与同次最终节点的占位符数量一致。

`NewDynamicScalarStreamQuery(ctx, client, DynamicScalarStreamQueryConfig[T])` 使用相同的基线、
MaxArguments、Options和Build合同，但Decode显式接收SQLValue，最终SQL必须精确返回一列。
列数门禁作用于同次Build的最终语句，基线模板的列数不能代替实际结果形状。
实际prepare元数据通过原预算后、首次step或业务转换前检查；即使结果为空，
多列也返回ErrScalarColumn及底层ErrStatementColumns，保留Mapping阶段和原Source失败证据。
schema使精确列数编译失效时失败，不自动换用另一种结果形状。
SQL NULL仍交付一个实际单元格，Decode可返回nil；空结果不调用Decode或消费者。
绑定与结果BLOB继续独立复制，不提供隐式Scanner或数值窄化；动态缓冲单列使用NewDynamicScalarQuery。

每次Run先由原Source按auto、mandatory或never核对资格、取得实际连接并固定预算，再运行Build及其全部defer。
原输入类型和累计字节先受检，失败不调用Build；最终渲染、参数或只读权限拒绝不能绕过原保护，
环境事务吞错仍不能提交先前写入。Build属于受信Go代码，闭包自己的副作用与并发仍由应用负责。

独立流观察在Build、最终渲染及语句冻结完成之后开始。取池和Build计入方法逻辑窗口，
不会被当作原生SQL或流Active；消费时间仍按原Deliver区间单独计量。
Build失败或异常不会产生游标或原生尝试，但原逻辑调用和Source责任继续等待其真实defer退出。
整个构造、SQL、解码、消费及同步收尾共享原方法总期限，不按SQL形状或下一行重新计时。

动态声明的PrepareOwned和PrepareJoinedOwned明确拒绝，不在后台执行任意Build或把调用方context转交给worker。
需要拥有型流时先声明静态NewStreamQuery或NewScalarStreamQuery；同步动态流仍保留原逐行预算、部分交付、
失败不撤回既有副作用及不自动重放的合同，不增加缓存或写返回。

## 严格单列流方法

`NewScalarStreamQuery(ctx, client, ScalarStreamQueryConfig[T])` 声明静态只读stream方法，
配置与ScalarQueryConfig相同，Decode显式接收一个SQLValue；目录Operation仍须为stream。
它返回原StreamQuery[T]，可同步Run，或按原传播规则调用PrepareOwned及PrepareJoinedOwned，
不提供缓存、动态Build、写返回或隐式SQLValue类型转换。

该声明在实际prepare元数据通过原预算后、首次step及任何Decode或消费前核对精确一列。
非空与空的多列SQL均返回ErrScalarColumn及Mapping阶段，不把第二列静默丢弃，
也不先执行表达式再从首行猜测形状。底层继续保留ErrStatementColumns及原Source失败证据，
原生报告的ColumnsRejected来自实际门禁，不通过宿主错误链推断。
使用源组件的精确列数编译合同，schema使原编译失效时失败，不自动换用另一种形状。

SQL NULL仍是一行中的实际单元格，Decode可以显式转换为nil业务值；拥有型Next此时仍返回true，
空结果才返回false。BLOB按原绑定及行合同独立复制，业务值可以在流结束后持有。
转换器、同步消费者和全部defer的真实责任、单槽、idle及总预算、原方法和原生及独立流观察，
以及加入原事务后的完整提交等待均沿原StreamQuery合同，不按标量转换缩短。

## 单槽拥有型流

`streamQuery.PrepareOwned(args)` 返回未开始的 `OwnedStream[T]`。准备只冻结原方法、来源、同步 Decode
及显式参数，BLOB 独立复制，不执行 SQL、登记调用或读取请求 context。仅限 NewStreamQuery 的静态
只读方法，mandatory 拒绝；不提供动态 Build、缓存或写返回。

先持有控制端，再调用 `owned.Start(ctx)`。Start 单次执行，并在调用方栈内由原 Source 核对资格，
auto 和 never 均须独立于事务、普通借用和其它后端 SQL 域；拒绝保留原域失败，吞错不能恢复事务提交。
Start 返回 nil 只表示准入及启动成功，首行、SQL prepare 或最终 EOF 仍可失败。方法总 Timeout 从
Start 开始固定，覆盖取池、解码、消费等待、defer 和终态日志，Next 不续期。

`owned.Next()` 返回 `(T, bool, error)`：有效行为 true、nil；完整 EOF 为零值、false、nil；失败无部分 T。
每个流只允许一个正在进行的 Next。单个原生 worker 保留真实游标，每次只向调用方交付一个行任务；
Decode 在 Next 调用方栈内运行，沿用至少读取一列、访问首错不可吞和返回即封闭 Row 的合同。
收到 T 后的消费区间持续到下一次 Next 或停止，不积累原生或 T 集合；应用自行保存的值由应用限制。
T 是独立业务值，Next 外启动的应用工作须由应用自行等待，流关闭不证明这些工作已完成。
来源 StreamIdleTimeout 覆盖当前行解码与消费等待，从不 Next 也会耗尽窗口并结束；总结果行数和字节
预算仍累计。后续失败可能发生在已消费部分行之后，既有外部副作用不撤回、不自动重放 SQL。

Decode 收到原行的私有标准取消与 SQL 域；业务 Value 回退原请求，仅在实际解码责任内访问，
不能替换私有取消树或取得 SQL 重入权。所有派生工作须在 Decode 内实际等待结束。
Decoder panic、nil panic 和 Goexit 沿 Next 原调用栈传播；后台只接收固定异常类别。
已进入的解码及全部 defer 即使取消后也须实际退出，游标、Source 引用和文件权威不会提前释放。

StopAdmission 先关闭本流交付资格，再通知原生取消，不关闭 Source。Close(ctx) 发出停止并等待
原生、解码任务、日志以及逻辑和流观察全部结束；返回原查询原因，等待预算不足返回本次 context 错误，
以后可继续 Close。未开始 Close 不执行 SQL，并永久拒绝 Start。Done() 返回只读完成通知，不主动停止；
关闭后用 Next 或 Close 读取原因，不能据通知推断成功 EOF 或整个 Source 文件已关闭。原 owner 负责
物理来源关闭。消费完最后一个 T 后仍须再 Next 确认 EOF；提前 Close 按取消处理，不伪造完整成功。

逻辑统计从 Start 到真实终态；独立流统计从取得原连接开始，排除取池，结束前等待 Native 和来源内
诊断实际退出。首个完整 T 进入交付消费区间时记录 TimeToFirstRow，Rows 保留已进入该区间的部分行；
Consumer 包含交付到下次 Next 或停止的等待，Decode 属于 Active。NativeDuration 仍包含游标内
解码与消费等待，两种慢判定分别保留。观察登记不可用只累计 Skipped 和有限诊断，SQL 仍执行一次。
解码显式错误保持映射阶段，不被后来的取消覆盖；原生报告只保存真实原生窗口，日志异常不改写已确认
的 SQLite 结果。不要在 Decoder 内无限预算等待本流 Close 或再次 Next，以免等待自身归还责任。

### 原环境事务内的强类型拥有流

`streamQuery.PrepareJoinedOwned(args)` 纯准备原静态只读方法及参数，接受auto或mandatory、拒绝never，
不支持动态Build、缓存或写返回。Start必须传播原Source.Transaction或JoinTransaction的活跃同源context；
缺失、普通借用、错源、跨后端或旧域均拒绝，不创建BEGIN、不独立取池。已准备的来源、方法、语句、参数、
解码器及观察身份不因公开句柄后来重赋值而切换。

Start在调用方原栈先保留原事务的派生工作责任，再以同一私有身份启动底层加入型流。
来源和提交等待登记先于宿主Deadline、Done及Err；原请求期限和取消通知仅在开始时固定，
后续原生启动不重新查询可变的调用方SQL标记。总预算从Start开始取方法Timeout、Source.OperationTimeout、
原请求及根事务期限的最早值，不能按Next续期；删除调用方取消链也不能隔离原事务停止或失权。

流使用原物理事务，可以读取该事务尚未提交的写入。原生连接独占覆盖开始观察、消费、finalize和原生收尾；
Decoder仍在Next调用方栈内运行，业务Value只在实际解码范围内回退原请求，私有取消和SQL许可优先。
重入Source SQL会因本流独占而拒绝并保留原事务失败，吞掉拒绝不能发布T。
解码、闲置、原生或收尾失败均不能被吞掉后提交；部分消费和提前Close不等于成功提前停止。

原生Done之后，强类型流继续持有外层事务与来源责任，直到独立流及逻辑观察真实退出，再完成最终复验和归还，
最后关闭强类型Done。父正文必须在返回前消费至完整EOF并等待该真实完成；如果提前返回，原事务保留
ErrBorrowUnjoined，撤权后等待已进入的Decode及全部defer、原生、Core观察和外层收尾真正结束，之后才真实回滚。
等待超时、原生Open为零或取消通知均不能代替这些退出事实，强类型Done也不证明父事务已经提交。

Native窗口、专用流统计和方法逻辑统计在各自实际结束时固定，均不表示外层事务提交。
随后外层事务责任的最终复验或同步收尾仍可能失败：整体返回Source阶段错误，异常收尾为Interrupted阶段，
已完成的原生报告及方法统计不回写。显式解码首错仍优先保留，不因随后取消或收尾失败而被替换。
应用应同时查看流的最终Next或Close原因与原Transaction结果，不以单一统计窗口补推提交或回滚。

## 同步缓冲消费

`query.ForEach(ctx, args, consume)` 复用该 Query 固定的来源、模板、读写预算、解码器与事务资格。consume 的类型为 `func(context.Context, T) error`，必须非空；包括空查询，nil 消费函数也拒绝并保留原域失败。回调应同步完成，响应原 context；每行 Decode 返回并永久封闭 Row 后，才把独立 T 交给消费函数。旧 Row 不能通过消费回调继续读取。

底层先完整读取并校验全部有界原生结果，再开始第一行业务消费。因此 MaxRows 或 MaxBytes 超限时不会调用 Decode 或 consume；首个业务回调也需要等待完整 SQL 结束。组件随后逐行映射、消费，不为 ForEach 额外积累 `[]T`，但完整原生 Go 缓冲仍占用内存，消费函数自行保存的 T 或其它对象由应用负责。该入口不交付原生游标或异步拥有型流，也不提供独立的消费者空闲计时器。

方法总 Timeout 从本次调用开始，覆盖 SQL、逐行 Decode、实际消费、defer 和日志。Decode 耗尽期限后不再开放该行消费；消费失败、取消、超期、panic 或 Goexit 停止后续交付，先撤销原域资格，再记录固定消费阶段，原事务吞错也不能提交。已完成的消费可能已经产生外部副作用，返回错误不等于这些副作用被撤回；需要整体原子性时应在同一业务事务中设计相应动作。

原 Source、池借用及环境事务责任持续覆盖实际消费函数与其 defer。Close 观察超时不会把仍在运行的消费声明为已退出。消费在完整 SQL 结束后进行，没有整段回调独占原生 SQL 槽；同源环境事务中后续 SQL 仍受原事务的单次 SQL 门禁，不构成仍持游标的并发读取权限。成功日志记录实际完成的消费行数，消费错误默认不展开业务值或宿主错误正文。

## 事务内写命令

NewCommand 固定原 client、方法、基础 SQLNode、StatementOptions 及两个正影响量上限。目录必须声明 `Operation: "insert"`、`"update"` 或 `"delete"`，并使用 `TxMode: "mandatory"`；SQLTemplate 与 RenderSQLite 的输出完全一致，首个单词必须与操作名一致，大小写不敏感。不接受前导注释、WITH、EXPLAIN 或通用 DDL 声明。Options 从 DefaultStatementOptions 开始，并明确设置 Write=true；构造不 prepare，实际语法及写权限仍由原生引擎核定。

在独立启动阶段，对包含 `Records.Rename` 的原目录使用以下声明。SQLTemplate 为 `UPDATE records SET name=? WHERE id=?`：

```go
options := sqlite.DefaultStatementOptions()
options.Write = true
prefix, err := core.SQLText("UPDATE records SET name=")
if err != nil {
    return err
}
middle, err := core.SQLText(" WHERE id=")
if err != nil {
    return err
}
rename, err := mapper.NewCommand(context.Background(), client, mapper.CommandConfig{
    Method: "Records.Rename",
    Nodes: []core.SQLNode{
        prefix,
        core.SQLBind(),
        middle,
        core.SQLBind(),
    },
    Options: options,
    MaxAffectedRows: 1,
    MaxTotalChanges: 8,
})
if err != nil {
    return err
}
```

业务随后显式进入 `source.Transaction(ctx, sqlite.TransactionDefault, action)`，在 action 收到的原 context 上调用 `rename.Run(txCtx, []sqlite.SQLValue{...})`。参数依次为 Text 名称和 Integer 主键。没有原同源活跃事务时固定拒绝，不创建 BEGIN、不等待独立池、不自动提交。旧来源或跨后端 context 同样拒绝。

| 配置或结果 | 业务含义 |
| --- | --- |
| MaxAffectedRows | 正上限，限制本条 DML 直接影响量 |
| MaxTotalChanges | 正上限，限制本条包含 trigger 和外键动作的累计变更 |
| CommandResult.RowsAffected | 原生 DirectChanges，不包含 trigger、级联或 REPLACE 冲突删除 |
| CommandResult.TotalChanges | 原生 Changes，包含 trigger 和外键动作 |

两个上限分别裁决；例如 UPDATE 直接影响一行且 trigger 插入一行时结果为 1 和 2。通过 INSTEAD OF trigger 写视图时直接值可为零，累计门禁仍然有效。零命中合法，不把零解释为执行失败。超限发生在实际 SQL 之后，组件先撤销原事务提交资格再记录有界 WARN；必须等外层真实回滚，不能用返回错误推断写入从未发生。

命令不交付 RETURNING 结果：只要原结果包含列元数据就拒绝，即使没有返回行。需要返回主键时使用显式 NewReturningQuery，不推断连接历史 last_insert_rowid。成功仅表示本条执行与两个门禁通过，不是外层事务已提交或持久化的证明；回滚后已经保存的独立计数仍表示曾发生的执行。

CommandError 提供固定摘要和 CommandFailureStage，显式错误链保留 ErrCommandFailed、参数、容量、期限及原来源原因。总 Timeout 覆盖原资格、SQL和同步日志，不续期、不自动重试。失败不交付部分 CommandResult；日志只使用静态方法槽与计数，容量/参数/期限 WARN、取消 DEBUG、执行/结果/异常 ERROR，后续成功恢复 INFO。来源门禁和最后交付仍由原 Source frame 记录。命令不自动删除外部缓存；本来源集合缓存按实际原生写窗口及隔离代际裁决，宿主的内存通知可显式使用原 DataSource.AfterCommit。

## 逻辑调用统计

NewClient 为原静态方法目录预留独立观察单元，Query 的五种交付入口、标量查询及 Command 都使用相同的固定方法身份。`client.Calls()` 交付按目录顺序排列的 `[]core.MapperCallSnapshot`；`client.CallReader()` 返回独立只读读者，`reader.Snapshot()` 交付 CallStatistics，包含 Calls、Skipped 和 SkippedSaturated。读者继续绑定原观察域，公开 client 重赋值、同名新来源或原 owner 关闭都不重绑；读者也不保留 Source 执行权或提供可写 observer。

每个方法快照提供 Open、固定路径/终态矩阵和三类固定延迟分布，使用 core.MapperCallLatencyBounds 的十六槽解释。MapperCallPreExecution 表示未选择数据库或缓存路径的资格与参数阶段；MapperCallDatabase 在即将调用原 Connection.RunObserved 或 StreamObserved 时选择，MapperCallCache 表示通过实际只读资格后进入集合缓存，真正回源时转为 Database。逻辑路径不能当成真实 SQLite prepare/step 尝试、物理 SQL 数量或提交行数；仅编译的只读资格与缓存命中不增加业务原生统计。

## 原生窗口统计与独立历史

NewClient 按原静态目录逐方法预留 natx-sqlite 的固定 StatementObserver，Query、Scalar、RETURNING、
ForEach 与 Command 在原 Connection.RunObserved 上使用对应原单元，不按 SQL、参数或请求生成标签。
同一 client 中同一方法的多个 Query 共享这一静态方法单元，不合并不同 client 或同名新来源。

ClientConfig.NativeSlowThresholds 可显式传入绑定原 Catalog 的 core.MapperSlowThresholds，
用统一默认及精确方法覆盖冻结1至300000毫秒阈值；nil 使用1000毫秒。
显式零策略、同名新目录或任何不完整身份均拒绝，空目录也执行完整核对。
构造在任何宿主 context 之前复制原完整阈值，后续 public policy 或配置重赋值不改变已经绑定的判定。
NativeSnapshot.SlowThresholdMilliseconds 单独表达静态基线，Statistics 保持初始全零，
Statistics.Slow 只在完整原生窗口耗时达到或超过阈值时增加，包括失败、取消和异常展开。
窗口外的消费或日志等待不延长慢窗口，原生慢计数不代表方法交付或事务提交。

`client.NativeStatements()` 返回原目录顺序的 `[]NativeSnapshot`；每项 Method 是原目录身份，
Statistics 是独立的 sqlite.StatementStatistics 值。`client.NativeReader()` 取得可独立保留的只读入口，
Snapshot() 不含 Source 或录制权限，原来源关闭和公开 client 重赋值后仍读原历史。空目录合法，
每方法内部自洽、跨方法非原子；无效读者或任一读取失败不交付前缀。

原生 Open 仅覆盖真正业务 prepare 到全部原生清理退出，包含窗口内的存储检查及同步压力诊断。
参数、资格、池等待和借用并发入场前拒绝不产生原生事件；窗口外的映射、消费和终态日志不计入 Open，
其真实 Source 容量、逻辑 Open 与关闭责任仍保留到同步收尾实际退出。

Completed 按 sqlite.StatementOutcome 减一索引，使用 StatementOK/Error/Cancelled/Panic 四种固定终态，
Goexit 属于 Cancelled。原生语法或权限失败是实际尝试，空查询成功仍为 Native OK；One 后来缺行才是逻辑 NotFound。
Rows 为完整原生成功行数；One只映射首行、ForEach窗口外消费失败不缩小完整原生行数，Stream须游标及同步消费完整成功才计入累计行数；
DirectChanges 与 TotalChanges 保留直接及累计执行影响量。完整原生成功后即使映射、消费、标量列数或双影响量门禁失败，
原生 OK 仍保留，方法逻辑失败及原事务实际回滚分别表达，不能从任一原生计数推断提交。

Durations 及 StatementLatencyBounds() 使用 natx-sqlite 固定的完整纳秒与十六非累计桶合同。
Skipped 只表达真实原生观察登记容量不足，未登记不补造终态，业务仍原路一次；计数与分布饱和不环绕。
原生读者本身不安装 HTTP、慢执行通知或后台采集；原生指标由显式 NativeMetrics 构造，逻辑指标出口仍只含逻辑三族。

| 逻辑终态 | 当前事实 |
| --- | --- |
| MapperCallOK | 查询、可缺失空结果、完整消费或本条命令执行成功，仍不是外层事务提交证明 |
| MapperCallNotFound | 必需查询未命中；消费函数返回的同名错误仍归消费失败 |
| MapperCallCancelled | 已明确的标准取消/期限，或原调用通过 Goexit 实际展开退出 |
| MapperCallError | 参数、来源、执行、映射、消费、结果或容量失败，原首错优先 |
| MapperCallPanic | 原执行与同步收尾异常展开，记录后继续传播原 panic 值 |

观察不在原 Source 登记责任之前调用宿主 context，也不在责任结束后为了分类遍历原错误。业务阶段已有明确失败时保持该终态，Source 撤权导致的后续取消不能覆盖映射或消费首错；来源阶段仅读取具体 BorrowError.Cancellation 的固定证据，没有明确取消证据的拒绝归错误。Open 与耗时持续覆盖原 Source 调用、同步映射/消费、defer 和日志，直到实际返回或展开，不通过超时提前归还。环境方法结束不等待外层事务以后才发生的提交或回滚。

如果观察无法登记，组件仍以原方法、原 context 和入场时固定预算执行原 Source 门禁，不补开事务、不借独立来源、不重复执行业务正文。Skipped 饱和累计这些未登记调用，SkippedSaturated 表示其累计已经饱和；它们不伪造普通完成事件。观察降级 WARN 和下一次恢复 INFO 使用固定门禁，仅在已受理的原 Source 回调内记录；未受理调用保留跳过数与原来源诊断，不在资源责任结束后追加日志。

各方法内部快照自洽，返回切片与数值独立；不同方法及跳过数不是同一时刻的原子全局视图。计数和完整纳秒累计采用饱和语义，不按任意请求、SQL或错误正文创建新标签。nil context、零值句柄和构造拒绝不产生有效方法调用；逻辑统计不包含原生尝试、结果行数、慢 SQL、缓存后端操作计数或消费者空闲指标，实际原生统计由独立入口提供。

## 逻辑指标出口

`client.CallMetrics(limits)` 使用原静态目录和历史观察读者，返回 core.MapperCallMetricsSource。
它只输出 namapper_method_calls_total、namapper_method_duration_seconds、namapper_method_in_flight 三族，
不以逻辑 Database 路径补造物理数据库尝试、行数或流指标。原来源关闭或公开 client 重赋值后，
已构造源继续读取原域历史，不恢复SQL权限；录制入口降级时仍可读已登记事件，未登记数量继续单独从 CallReader 读取。

```go
callMetrics, err := client.CallMetrics(core.DefaultMapperMetricsLimits())
if err != nil {
    return err
}
body, err := callMetrics.Prometheus(context.Background(), core.DefaultMapperPrometheusLimits())
if err != nil {
    return err
}
```

宿主可把 body 交付到自己管理的采集响应，Content-Type 使用 core.MapperPrometheusContentType。
组件不安装HTTP路由、不启动后台采集。每个方法十九个结构样本、七十条完整展开序列，
MapperMetricsLimits.MaxSeries 默认100000，必须覆盖整份目录；一个方法预算69拒绝、70完整成立。
结构样本可通过 Snapshot(ctx) 读取，Descriptors 与 WorstCaseSeries 用于事先核对完整合同。
Prometheus 的独立 MaxBytes 默认1MiB、合法1字节至16MiB，超限或取消不返回前缀或部分族。
标签只取原受信 method、driver、datasource、operation 和固定 path/outcome/status，不含SQL、绑定或宿主错误。
`callMetrics.Neutral(core.DefaultMapperMetricsBridgeConfig())` 可显式建立中立目录与固定标签域，
再用桥的 Snapshot(ctx, nametrics.DefaultSnapshotLimits()) 取得中立样本，nametrics 对应导入 `nasa/nametrics-core`。
中立目录序列预算、每族标签域预算、
采集标签字节预算与文本预算独立生效，任何不足都不交付部分结果；桥只含该原逻辑源三族。
Counter 保留完整 uint64，gauge 仅在不大于2^53时精确转换，超过时拒绝整份快照。
桥不安装采集任务或恢复来源权限，命令逻辑成功仍不是外层事务持久提交。

## 插入并返回主键

以下片段使用独立准备的 source/client。目录方法 Records.InsertID 声明 query、mandatory，
SQLTemplate 为 `INSERT INTO records(name) VALUES(?) RETURNING id`，Datasource 与原 source 同名。
主键来自本条返回列；只有原 Transaction 成功返回，应用才能继续把它作为已提交记录使用。

```go
prefix, err := core.SQLText("INSERT INTO records(name) VALUES(")
if err != nil {
    return err
}
suffix, err := core.SQLText(") RETURNING id")
if err != nil {
    return err
}
options := sqlite.DefaultStatementOptions()
options.Write = true
insertID, err := mapper.NewReturningScalarQuery(context.Background(), client, mapper.ReturningScalarQueryConfig[int64]{
    Method: "Records.InsertID",
    Nodes: []core.SQLNode{prefix, core.SQLBind(), suffix},
    Options: options,
    MaxAffectedRows: 1,
    MaxTotalChanges: 1,
    Decode: func(ctx context.Context, value sqlite.SQLValue) (int64, error) {
        if value.Kind != sqlite.Integer {
            return 0, mapper.ErrInvalid
        }
        return value.Integer, ctx.Err()
    },
})
if err != nil {
    return err
}
var id int64
err = source.Transaction(context.Background(), sqlite.TransactionDefault, func(ctx context.Context) error {
    var queryErr error
    id, queryErr = insertID.One(ctx, []sqlite.SQLValue{{
        Kind: sqlite.Text,
        Text: "created",
    }})
    return queryErr
})
if err != nil {
    return err
}
```

## 独立原生指标出口

`client.DatasourceMetrics(core.DefaultMapperMetricsBridgeConfig(), recordRows)` 交付同一命名来源的逻辑调用、原生 SQL 尝试和结果流的公共 `namapper_*` 指标。原生结构化约束、数据库失败和取消各计入对应结局。查询映射失败保留已经完成的原生结果，结果流另计实际交付行，写操作累计直接影响量。关闭 `recordRows` 时省略行数系列。读者只访问固定观察单元，无需取连接或执行 SQL。

`client.NativeMetrics(mapper.DefaultNativeMetricsConfig())` 返回实现 nametrics-core.Reader 的 NativeMetricsSource，
其 Catalog() 和 Snapshot(ctx, limits) 可显式交给中立 Collector 或 Group；对应导入
`metrics "nasa/nametrics-core"`。它直接绑定原 Native 只读历史与静态身份，不绑定 Source 权限，
来源关闭、公开 client、目录或指标源句柄重赋值都不会重绑已经开始的采集。

| 原生指标族 | 类型与固定业务含义 |
| --- | --- |
| namapper_sqlite_native_statements_total | Counter，outcome 为 ok/error/cancelled/panic，均为真实原生窗口终态 |
| namapper_sqlite_native_duration_seconds | Histogram，status 为 success/failure/cancelled，Panic 归失败 |
| namapper_sqlite_native_in_flight | Gauge，仅业务 prepare 到全部原生清理退出 |
| namapper_sqlite_native_rows_total | Counter，原生完整成功返回行数，不是映射或消费成功数 |
| namapper_sqlite_native_direct_changes_total | Counter，原生完整成功的直接影响量，不是提交量 |
| namapper_sqlite_native_total_changes_total | Counter，包含 trigger/级联的累计执行影响量，不是持久量 |
| namapper_sqlite_native_skipped_total | Counter，原生观察登记容量不足，业务仍沿原路径一次 |
| namapper_sqlite_native_slow_total | Counter，原生完整窗口达到原方法冻结阈值，包含失败与取消 |

每个方法八族、十三结构样本、六十四展开序列，包括三个完整十六桶直方图及 sum/count。
固定标签只有原目录的 method/driver/datasource/operation 和上表枚举，不含 SQL、参数、路径或请求身份。
原生短窗口不使用现有逻辑或完整驱动尝试的指标名称；Native OK 可能同时对应逻辑失败、迟到取消或原事务回滚。

NativeMetricsConfig 分别约束 CatalogLimits 的 MaxFamilies/MaxSeries 与 DomainLimits 的
MaxCombinations/MaxLabelBytes；默认完整目录100000序列、每族100000组合及1MiB标签值。
预算必须覆盖整份静态目录，单方法 MaxSeries=63 拒绝、64 完整成立，空目录没有族或序列。
Snapshot 的 metrics.SnapshotLimits 是独立的累计标签值预算，默认1MiB；不足或取消不交付前缀。
计数直接保留完整 uint64，直方图保留非累计整数桶和秒单位 Sum；gauge 仅在不大于2^53时精确转换，
超过时整份拒绝 ErrNativeMetricPrecision。饱和事实沿原生统计保留，不用舍入替代。

```go
nativeMetrics, err := client.NativeMetrics(mapper.DefaultNativeMetricsConfig())
if err != nil {
    return err
}
nativeBody, err := nativeMetrics.Prometheus(
    context.Background(),
    metrics.DefaultSnapshotLimits(),
    metrics.DefaultPrometheusLimits(),
)
if err != nil {
    return err
}
```

宿主自行交付 nativeBody，Content-Type 为 metrics.PrometheusContentType。
PrometheusLimits 的独立文本预算默认1MiB、合法1字节至16MiB，超限或取消不交付部分文本。
本入口不合并逻辑三族，不安装 HTTP、定时采集或慢执行通知；可在宿主中按中立固定目录显式组合。
