# namapper-core

分页绑定值、同步批次划分、结构化 SQL 节点、动态片段组合、固定白名单排序、稳定枚举序号映射及显式Ordinal JSON codec、有界缓存身份、强类型 codec、静态方法目录、逻辑调用观测与固定慢执行及错误日志许可策略。分页保留正 limit、非负 offset 及
int64 范围；批次借用原切片，不改变事务边界；PostgreSQL 渲染按绑定节点分配序号，MySQL 渲染
独立问号参数；排序只从已冻结目录选择字段与有限方向。
固定方法目录还可预留十二类缓存事件计数，交付不含记录、执行及关闭能力的只读快照句柄。

导入 `nasa/namapper-core`，Go 包名 `namapper_core`。本包没有数据库 I/O、连接池、后台任务或全局状态。

## 稳定枚举序号

`NewMapperEnum([]MapperEnumMember[T])` 冻结Go整数枚举值与有符号32位持久序号的一对一关系，
T支持有符号或无符号整数底层类型。Value是业务常量，Ordinal是数据库和缓存共同保存的值；
两者可以不同，不按iota、常量数值或声明排列推断序号。重新排列映射成员不改变已有编码。

```go
type OrderState uint16

states, err := namapper_core.NewMapperEnum([]namapper_core.MapperEnumMember[OrderState]{
    {Value: OrderState(73), Ordinal: 0},
    {Value: OrderState(19), Ordinal: 1},
})
```

声明须包含1至MaxMapperEnumMembers（4096）个成员，Value和Ordinal各自唯一，重复或超量整体拒绝。
构造冻结独立副本，Members返回原声明顺序的独立副本；公开句柄换头不改变已有副本的原映射。
Ordinal(value)仅接受已声明的业务值，FromOrdinal(ordinal)仅接受已声明序号，未知值返回
ErrMapperEnumValue；无效映射返回ErrMapperEnumDefinition。零值业务状态及零序号也须显式声明，
错误返回的T零值不表示成功解码。较宽的数据库或JSON整数须先核对32位范围，不能先截断再查表。

映射只做显式转换，不执行数据库或缓存操作，也不调用业务String、Marshaler或日志方法；
可并发读取，格式化只输出固定摘要。与Rust MapperEnum互通时按原ordinal合同填写映射，
原派生实现使用变体声明位置，显式Rust判别值不作为该派生序号；手工实现可使用其它稳定i32序号。

`NewEnumJSONCacheCodec(mapping, maxBytes)`返回显式CacheCodec[T]，只按原Ordinal编码单个枚举；
`NewEnumListJSONCacheCodec(mapping, EnumListJSONCacheCodecConfig)`返回CacheCodec[[]T]，可用于
查询集合及零或一项首行缓存。两者冻结原映射，沿用CacheCodec的同步完成、取消、独立输入/输出及
字节上限，普通Go JSON编码器的业务MarshalJSON不会被调用，也不自动安装全局codec。

标量输出规范十进制i32整数JSON。解码要求唯一整数字面量及已声明序号，JSON四种标准空白可出现
在值两侧；负零`-0`、小数、指数、字符串、null、布尔、对象、尾随值和超出i32均拒绝。
该接受集合与Rust serde EnumOrdinal的整数合同一致，不把Go常量值写入共享持久状态。

集合输出整数JSON数组，nil及空Go切片均编码为`[]`，解码`[]`得到非nil空集合，JSON null拒绝。
MaxBytes须为1至MaxCacheCodecBytes，MaxValues须为1至MaxEnumCacheValues；编码及解码在进入下一项
之前核对集合长度，未知项、嵌套、类型或容量失败均不交付部分集合或编码。集合MaxValues独立于
映射的4096成员上限，允许业务结果重复使用同一已知状态。输入解析仍受完整字节预算限制。

```go
codec, err := namapper_core.NewEnumListJSONCacheCodec(states, namapper_core.EnumListJSONCacheCodecConfig{
    MaxBytes: 1024,
    MaxValues: 100,
})
```

无效映射返回ErrMapperEnumDefinition，非法预算返回ErrCacheCodecInvalid；实际未知/超范围值可用
errors.Is识别ErrMapperEnumValue，JSON类型或语法拒绝为ErrJSONCacheInvalid，容量为ErrCacheCodecCapacity。
codec不访问数据库或缓存、不自动迁移旧Go常量JSON，Decode的回写建议始终为false。

## 分页输入与绑定

NewPageRequest 接收从一开始的页码及正的页大小，默认最大页大小为 1000；
NewPageRequestWithMaxPageSize 使用业务明确的正上限。偏移按 `(pageNo-1)*pageSize` 计算，先检查
无符号乘法，再检查 limit 与 offset 是否可表示为 int64；溢出返回 ErrPageOverflow，不环绕或裁剪。

PageFromOffsetLimit 与 PageFromValues 接收已经计算的偏移及条数，只检查基本不变量，允许明确的大页。
ValidateWithMaxPageSize 可在业务入口施加自己的上限；默认上限不会自动套用到已有绑定材料。

PageRequest 的字段私有，零值无效。Values 返回核验后的 PageRequestValues 副本，修改该副本不改变
原分页。WithOffsetLimit 计算新值，原值始终不变。宿主仍应根据查询代价、授权和接口合同选择合理
页大小，合法分页不等于获得读取权限或稳定排序。

```go
page, err := namapper_core.NewPageRequest(3, 50)
if err != nil {
    return err
}
values, err := page.Values()
if err != nil {
    return err
}
// 将values.Limit和values.Offset作为两个独立参数交给数据库adapter。
```

JSON 形状为 `{"limit":50,"offset":100}`，最多 MaxPageJSONBytes 即 256 字节。必须包含且只包含两个
字段；重复、未知、缺失、null、负零、非整数、超范围或额外内容拒绝。解码先完整校验候选，失败保留接收者
原值。序列化零值同样拒绝。接收者解码与其它读写的并发同步由宿主负责。

## 借用批次

BatchChunks 接收原切片和正的最大批次大小，返回同步 iter.Seq。空输入不产生批次，最后一批可短于
上限，int 最大批次也不会发生加法环绕。序列可重复遍历，消费者提前 break 就立即停止。

批次共享原元素，元素修改会反映到原切片；每批 cap 限制为该批长度，append 不会覆盖后一批。
本包不复制元素、不执行 SQL、不提交事务、不处理部分提交或选择重试策略。宿主负责元素的生命周期、
并发访问及每批实际执行的完成事实。

## 结构化 PostgreSQL 渲染

动态分支由宿主先选择，再将 SQLText、SQLBind 和 SQLBindList 组成最终有序节点。文本只来自受信
静态材料；值通过原数据库 adapter 独立绑定。RenderPostgres 从 `$1` 连续分配序号，返回最终 SQL
与实际绑定数，adapter 必须按相同顺序提供相同数量的值。它不扫描或替换文本中的问号。

| 边界 | 合同 |
| --- | --- |
| SQLText | 有效 UTF8、无 NUL、最多 MaxSQLBytes；空片段可用于动态分支 |
| SQLBindList | 1 至 MaxSQLBinds 项，只生成逗号分隔的占位符，不包含括号 |
| MaxSQLNodes | 每次最多 16384 个节点，零值节点拒绝 |
| MaxSQLBytes | 展开后、规范化前最多 1MiB；压缩空白不能绕过总量门禁 |
| MaxSQLBinds | 每次最多 65535 个标量及列表元素；不是所有 adapter 的可用参数数承诺 |

全部声明和展开预算通过后才分配输出。外部 ASCII 空白与逗号间隔规范化，单引号字面量、双引号
标识符与完整单层块注释内部内容保留；支持双写引号和 E 字符串的反斜杠转义。文本可跨多个节点
形成一个字面量，但绑定节点必须处于引号和注释之外，且不能被两侧标识符或相邻绑定吞并。

文本中未引用的美元数字参数拒绝，避免绕过结构化绑定计数。行注释、美元引用、嵌套块注释、
未闭合引用、相邻字符串的隐式连接、普通字符串或引用标识符中的反斜杠明确拒绝，不猜测不同引用规则后改写文本。
容量或结构拒绝只返回固定错误，没有部分 SQL。SQLNode 的默认格式化不展开文本。

本包不验证完整 SQL 语法、参数类型、命令数量或执行权限，也不把任意业务值、排序字段或请求材料
变成安全 SQL。标识符必须经过宿主固定目录选择，业务值始终独立绑定。返回的 SQL 是显式正文，
不得直接写入普通诊断。本包不拥有事务，不执行或自动重试查询。

## 结构化 MySQL 渲染

RenderMySQL 接收相同的 SQLText、SQLBind 和 SQLBindList 节点，按最终顺序生成问号，并返回真实
绑定总数。值始终由原 adapter 按相同顺序独立绑定，不插值或对值做文本转义。节点、绑定总数及
规范化前的总字节遵守相同上限；每个问号按一个字节计量，不套用美元序号的展开长度。

支持单引号字符串和反引号标识符，包括双写引号及双写反引号；其中的空白、逗号和问号保留原样，
不计入绑定数。引用可跨文本节点，结构化绑定不能出现在引用内部或紧贴标识符及另一绑定。
外部 ASCII 空白和逗号间隔按统一规则规范化，失败没有部分 SQL。

为使已声明的引用语义不依赖连接的 SQL 模式，双引号、反斜杠、全部行注释和块注释、未闭合引用、
相邻字符串的隐式连接明确拒绝，包括可执行注释与 hint。文本中未引用的问号和美元数字参数拒绝；
业务参数必须来自结构化绑定节点。单引号或反引号内部的这些普通字符仍按引用内容处理，反斜杠除外。

动态 MySQL 条件使用 SQLTrim.ApplyMySQL，再交给 RenderMySQL；SQLTrim.Apply 继续采用
PostgreSQL 引用规则。非空冻结片段携带方言身份，不能跨方言裁剪或渲染，避免已解释过的引用对象
在组合时被另一套规则重新解释。普通文本和绑定节点可按目标方言分别渲染，片段为空时仍返回公共的
有效空文本节点。MySQL 裁剪同样在正文、前后缀组合及最终完整查询处复验引用、绑定和容量。

本包不确认列存在、完整 SQL 语法、命令数量、数据库权限或连接模式，也不提供 MySQL 连接与事务。
宿主仍须把静态 SQL、标识符目录和实际参数绑定作为同一查询合同管理。

## 结构化 SQLite 渲染

`RenderSQLite(nodes)` 接收有序 SQLText、SQLBind、非空 SQLBindList 及 SQLite 冻结片段，生成匿名问号及完整绑定数。
总节点最多 MaxSQLNodes、展开 SQL 最多 MaxSQLBytes，总参数最多 MaxSQLiteBinds（32766）；共享
SQLBindList 构造成功不表示最终 SQLite 总量一定合法。全部总预算在正文分配前核定，失败无部分 SQL。

SQLite 字符串不把反斜线当成引号转义。单引号字符串、双引号或反引号标识符、方括号标识符和
完整块注释保持原字节，包括内部空白、问号及其它参数形状；引号允许跨文本节点，双写引号规则
按 SQLite 解释，方括号在首个右方括号结束。仅裁去最终文本首尾空白，不压缩内部间隔或改写注释。

SQL 代码中的原始 `?`、`:name`、`@name`、`$name` 及其编号形式拒绝；绑定只能来自结构节点。
行注释、手写模板占位文本、未闭合引用或块注释、落入引用或注释的结构绑定、与标识符或数字及
另一绑定相邻的节点均拒绝。SQLText 是受信静态 SQL，不能承载请求文本、任意标识符或参数值。

MySQL 与 PostgreSQL 的冻结动态片段已经按各自引用规则解释，即使同为问号也不能交给
RenderSQLite；SQLite 片段同样不能交给其它方言的 trim 或最终渲染。动态条件与赋值先使用
SQLTrim.ApplySQLite，再由 RenderSQLite 统一生成绑定。实际值须按同一顺序交给 `natx-sqlite`
的受检 Statement，不插值、不自动展开 BLOB；本组件不解析条件模板或执行类型映射。
本入口不证明完整 SQL 语法、单语句、只读性、数据库权限或事务资格；这些仍由原生执行器裁决。
固定来源、静态目录、受管映射及事务内写命令可使用独立的 [namapper-sqlite](../namapper-sqlite/README.md)。

## 固定排序目录

NewOrderCatalog 接收 OrderFieldConfig，明确业务 Name 到静态 SQL 字段的映射。名称为 1 至 64 字节
普通 ASCII 标识符，SQL 只能为 column 或 alias.column，每段最多 63 字节且首字母或下划线，后续
仅含字母、数字和下划线。表达式、引号、注释、命令、空段和额外路径段拒绝，不通过转义任意输入来
取得排序权限。目录最多 MaxOrderFields 即 1024 项，空目录和重复业务名称拒绝。

构造冻结全部名称和字段；候选列表或已生成节点的修改不改变目录。目录与值副本共享只读映射，可并发
生成独立排序节点，不拥有数据库或后台任务。目录零值和空指针拒绝请求，默认格式化不展开业务材料。

OrderBy 接收最多 MaxOrderTerms 即 64 个 OrderRequest，每项按精确业务名称查找字段，再确认 Asc
或 Desc。未知名称、非法方向或超限时整组拒绝，没有部分 SQL。空请求返回有效空文本节点和 false，
非空成功返回完整 ORDER BY 节点和 true；可与原 SQLBind 节点组合，不新增或重排参数。
请求顺序和重复项保留，不自动去重或追加主键；生成节点后再修改请求不改变该节点。

ParseOrderDirection 只接受精确的 Asc、Desc，JSON 同样只接受这两个字符串，输出保持相同名称；
SQL 渲染使用固定的 ASC、DESC。零值、其它整数、对象、空值、大小写变化及首尾空格拒绝，不选择
默认方向。方向 JSON 最多 MaxOrderDirectionJSONBytes 即 32 字节，解码失败保留原方向。
OrderRequest 是待校验材料，业务仍须先检查外部解码错误，不能把原始请求当作已批准排序。

业务必须根据查询语义明确批准目录，字段形状合法不证明列存在、可读权限、索引或分页快照稳定。
名称不 trim 或折叠大小写，SQL 保留原字段拼写并使用数据库的普通标识符规则，不自动添加引号。

## 动态 trim、where 与 set

NewSQLTrim 冻结 SQLTrimConfig 中受信的 Prefix、Suffix、PrefixOverrides 与 SuffixOverrides。
常见 WHERE 策略使用 Prefix 为 WHERE、PrefixOverrides 为 AND 和 OR；SET 策略使用 Prefix 为
SET、两侧裁剪词为逗号。前后缀各最多 MaxSQLTrimAffixBytes 即 1024 字节，有效 UTF8 且无 NUL；
每侧最多 MaxSQLTrimOverrides 即 16 个裁剪词，每项原文本最多 MaxSQLTrimTokenBytes 即 64 字节。
裁剪词只能是普通 ASCII 词或逗号，空词和任意替换表达式拒绝。

SQLTrim.Apply、SQLTrim.ApplyMySQL 与 SQLTrim.ApplySQLite 接收各自方言的结构化节点，先核实总预算与引用结构，再按声明顺序在首尾各删除一个
完整匹配词。关键字忽略 ASCII 大小写，但不能从 ANDROID 等标识符中删除 AND；逗号作为分隔符
匹配，与相邻值是参数、数字、字面量还是字段无关。每侧只处理第一个匹配项一次，不循环吞掉多个
运算符或分隔符。Unicode 边缘空白、美元或 Unicode 标识符的歧义词边界明确拒绝。

空节点、空白正文或裁空条件返回有效空文本节点和 false，不输出 WHERE、SET 或前后缀。非空返回
冻结片段节点和 true，可继续嵌套或与原 SQLBind、SQLBindList 和其它节点组合；没有局部参数序号。
最终 RenderPostgres、RenderMySQL 或 RenderSQLite 统一生成美元序号或问号，再检查方言、全部节点、完整 SQL 大小、绑定总数及绑定位置。
前后缀不能把参数吞入引号、注释或标识符，失败没有部分 SQL。

正文在裁剪前仍受普通节点和展开预算约束，裁剪不能绕过容量门禁；加上前后缀后再次核对 1MiB
展开上限。局部片段通过不代表完整查询一定能通过最终预算。目录和已生成节点不受原候选列表变化
影响，可并发独立应用；SQLTrim 的空指针和零值拒绝，默认格式化不展开静态 SQL 材料。

ApplySQLite 保留正文内部空白、反斜线字符串、引用标识符与完整块注释的原字节，不按其它方言压缩文本；
局部裁剪仅移除 ASCII 外部空白，Unicode 边缘明确拒绝。SQLite 的局部片段和最终展开均受全局
MaxSQLiteBinds 即 32766 个参数约束，不能通过嵌套多个已合法片段越过总上限。基础节点由应用先选择，
例如 WHERE 的正文可由 `SQLText("AND id=")` 与 SQLBind 组成，随后把生成片段接到受信 SELECT 节点后；
绑定值始终单独提供。片段成功只证明结构与预算成立，不能代替原生单语句、读写权限或事务门禁。

## 参数 JSON 与缓存字段

CacheNullArg、CacheBoolArg、CacheInt64Arg、CacheUint64Arg、CacheFloat64Arg 和 CacheStringArg 接收明确参数名及实际
绑定值，冻结不透明 CacheArg。名称为 1 至 MaxCacheArgNameBytes 即 64 字节普通 ASCII 标识符；
参数对象和观察副本共享不可变事实，默认格式化不展开名称、标量或摘要，零值及空参数指针拒绝。

整数完整保留 int64、uint64 范围，经过 JSON 值表示后不再区分原整数位宽。字符串必须是合法 UTF8，
保留空串、控制字符、NUL 与 Unicode 内容，不 trim、规范化或进行 HTML 转义。空值与字符串 null、
布尔值与同文字符串、整数与同文字符串各自具有不同 JSON 身份。

CacheFloat64Arg 只接收实际绑定的有限 float64，使用最短可回读数字。正负零分别为 0.0、-0.0；
整数值浮点数仍保留小数点，例如 1.0 与整数 1 的身份不同。十进制指数在负五至十五之间使用
小数形式，其余使用小写 e 和明确指数符号，不保留指数前导零，例如 0.00001、1e-6、1e+16。
NaN 与正负无穷大拒绝，不隐式转成 JSON null。较窄浮点数转成 float64 后应按实际绑定值处理，
不能把其原始短文本或浮点近似值当作精确整数身份。

CacheHashKey 使用实际最终 prepared SQL 及按占位符顺序排列的参数，输出共享缓存字段格式：

```text
sql:<最终SQL>:<参数一JSON的SHA256>:<参数二JSON的SHA256>
```

每个摘要为 64 个小写十六进制字符；没有绑定值时字段只有 sql: 与原 SQL。函数不再次规范化 SQL，
名称不额外进入默认字段，参数顺序和重复项保留。宿主 adapter 负责提供与实际执行一致的完整绑定
集合及顺序，不能把缺少参数、字段自洽或得到缓存身份当作获得查询权限。

| 边界 | 合同 |
| --- | --- |
| MaxCacheArgJSONBytes | 每项实际 JSON 展开最多 1MiB，控制字符转义同样计量 |
| MaxCacheArgs | 每次最多 4096 个绑定位置 |
| MaxCacheIdentityJSONBytes | 各位置原 JSON 长度合计最多 4MiB，重复使用同对象仍逐位置计量 |
| 最终 SQL | 1 至 MaxSQLBytes 字节、有效 UTF8 且无 NUL，原字节完整保留 |
| MaxCacheHashKeyBytes | 字段最多为 4 加 MaxSQLBytes 加 65 乘 MaxCacheArgs 字节 |

先核实全部参数和预算，再交付完整字段；失败没有半段字段。字段包含完整 SQL，属于显式缓存材料，
普通诊断不输出完整字段。任意结构体没有隐式构造入口。
上述参数构造器不调用宿主 JSON 方法或选择编码器，也不执行查询、读写缓存、安装全局缓存或自动重试。

字段身份不包含数据源、Mapper 或租户命名空间。宿主必须把字段放入明确绑定的数据源及业务隔离
命名空间，并负责失效；相同 SQL 与参数不能据此跨来源共享结果或绕过授权。

CacheHashKeyWithSuffix(finalSQL, template, args)显式生成sql:最终SQL:展开后缀，替代默认逐参数摘要。
模板使用{name}引用参数原名，只允许普通ASCII标识符，不支持路径、嵌套括号或括号转义；空模板保留末尾冒号。
引用只能指向标量；未引用的列表或对象仍须有效且计入整批JSON预算。同名重复绑定只有JSON字节完全相同时才接纳。
参数文本、NUL、控制字符和Unicode原样保留，替换值中的括号不递归求值，也不自动转义分隔符。
模板最多MaxCacheHashKeyBytes字节，引用次数最多MaxCacheArgs，完整字段仍不得超过MaxCacheHashKeyBytes。
所有括号必须配对；结构、名称、类型、全批及展开预算全部通过后才交付字段，失败不会输出部分正文。

后缀不会自动补入未引用参数的摘要，且不同标量可能具有相同文本表示。共享此字段的宿主必须固定一致的类型合同，
让模板对所有影响结果的参数保留无歧义身份；否则可能复用不匹配的缓存值。显式字段包含标量正文，只用于受信缓存域，
不能写入普通日志。本入口不改变已有CachedQuery的默认字段策略，不取得SQL、来源或缓存的执行权限。

CacheListArg 将有序的已冻结 CacheArg 值组合成一个完整 JSON 数组参数。元素可以是上述标量或
其它数组及对象，保留顺序与嵌套；空切片表示空数组，与 CacheNullArg 的空值身份不同。空元素指针或
零值元素拒绝，需要 JSON null 时显式使用 CacheNullArg。原元素对象或候选列表变化不改变父参数。

每层最多 MaxCacheListItems 即 1024 个元素，最多 MaxCacheValueDepth 即 32 层容器，整值最多
MaxCacheValueNodes 即 16384 个节点；标量深度为零，每个容器、对象成员名和子值按出现次数计量，复用同一
子值仍完整计量。实际 JSON 的括号、逗号与全部子值受单参数 1MiB 预算约束。全部门禁通过后
才拼接独立 JSON 材料并冻结摘要，不保留可变的子元素引用，不递归调用宿主编码器。

一个数组值对应一个缓存绑定位置，例如一个完整 JSON 参数；SQLBindList 表示多个独立 prepared
参数时，应按实际各位置提供对应 CacheArg，不能用一个数组身份替代完整的绑定序列。本包只生成
缓存身份，数据库 JSON 类型绑定与解码仍由宿主 adapter 明确处理。

CacheObjectArg 接收显式 CacheObjectField 列表，按成员 Name 的原始 UTF8 字节升序冻结一个完整
JSON 对象。输入列表顺序不影响身份，不做大小写折叠或 Unicode 规范化；排序不按转义后的 JSON、
自然数字或区域规则比较。成员名是 JSON 数据，可以为空或含控制字符，不作为 SQL 标识符使用。
精确重名拒绝，不采用最后一项覆盖；空切片表示空对象，与 null、空数组及字符串 {} 分别具有不同身份。

每个对象最多 MaxCacheObjectFields 即 1024 个成员，成员原名最多 MaxCacheObjectKeyBytes 即
1024 字节且必须是合法 UTF8。值必须已冻结，可以是标量、数组或对象。成员名与子值的 JSON 展开、
引号、冒号、逗号和括号全部计入同一 1MiB 预算；成员名也计入 16384 节点上限，对象与数组共享
32 层深度上限。全部预算通过后再排序与编码，结果不保留可变的原列表或子值句柄。

共享此身份的两端必须使用相同的成员排序和 JSON 编码合同；任意结构体字段顺序或保留插入顺序的
对象编码不能直接视为等价。完整 JSON 值应使用数组或对象构造器；把原始 JSON 正文交给
CacheStringArg 得到的是字符串身份，其引号和内容都属于值，不能替代实际 JSON 对象绑定。

## 规范SQL参数与共享身份

NewCacheSQLBindings按prepared位置冻结CacheSQLParameter的Kind与Nullable，最多4096个位置，空列表合法。
Bind(args)先完整核对数量、类型和累计JSON预算，再返回不公开材料的CacheSQLArguments。
SQL适配器须先在原来源责任内解除指针与driver.Valuer；本入口拒绝Valuer且不调用Stringer、JSON方法或其它宿主转换。

`bindings.ValidateArguments(arguments)`复验快照是否来自原bindings.Bind，原绑定及快照的值副本
保持同一身份；空、零值或另一份声明返回ErrCacheSQLBindingInvalid，即使参数类型、正文和摘要
完全相同也不能替代原声明。实际SQL值和缓存字段应从这一份原快照共同导出，CacheSQLSuffix.HashKey
使用同一声明门禁。该验证只读不可变身份，不授予Source、事务、SQL或后续执行资格。

| Kind | 接受值及规范SQL类型 |
| --- | --- |
| CacheSQLBool | bool及同底层类型的名称类型，交付bool |
| CacheSQLInt64 | int、int8、int16、int32、int64及名称类型，交付int64 |
| CacheSQLUint64 | uint、uint8、uint16、uint32、uint64及名称类型，交付uint64 |
| CacheSQLFloat64 | 有限float32或float64及名称类型，交付float64并保留正负零 |
| CacheSQLText | 合法UTF8字符串及名称类型，交付string |
| CacheSQLBytes | 最多1024个uint8元素的切片及名称类型，交付独立[]byte |
| CacheSQLTimestampMicros | time.Time，交付移除单调时钟、转为UTC并向下截断到微秒的time.Time |
| CacheSQLJSON | NewCacheSQLJSONValue产生的值，交付与缓存身份同源的JSON正文string，不接受Nullable |
| CacheSQLCalendarDate | time.Time的日历年月日，交付该日期的UTC零时time.Time，忽略原时分秒与时区偏移 |
| CacheSQLClockTimeMicros | time.Time自身的时分秒，交付微秒精度HH:MM:SS文本，忽略日期与时区偏移 |

有符号、无符号、布尔、文本、浮点与时间声明不相互转换，不接受uintptr、任意对象、数组或嵌套列表。
Nullable为true时允许SQL NULL；nil字节切片按NULL处理，非nil空字节切片保留为空字节值。
值的规范类型不表示任意数据库都支持它，实际驱动资格和prepared绑定仍由适配器裁决。
同一缓存命名空间及SQL的使用者必须保持相同的参数类型合同，不能混用不同驱动绑定语义。

CacheSQLTimestampMicros只接受标准time.Time及其类型别名，不接受具有同一底层结构的自定义类型。
按UTC规范后的年份必须在1000至9999之间，零值时间拒绝；SQL NULL须用Nullable和nil显式表达。
实际SQL值与缓存身份都先截断至微秒，同一瞬间的时区表示及同一微秒内的纳秒差异共享身份。
时间身份使用UTC RFC3339字符串，小数按无、三位或六位表达；文本参数不自动解析成时间。
该声明适用于数据库微秒精度；更低精度列的舍入、会话时区和SQL转换仍由宿主配置，不能假设任意列具有相同语义。

CacheSQLCalendarDate表达SQL DATE的日历值，先读取输入自己的年月日，再构造UTC零时，不把输入当作需要转换时区的瞬间。
因此相同日历日期的不同时间或时区表示共享身份，同一瞬间在不同时区产生不同日历日期时保留不同身份。
年份限1000至9999，零值时间拒绝，NULL沿Nullable/nil合同；身份字符串固定为YYYY-MM-DD。
SQL须使用日期类型或明确DATE转换，不能把本声明用于需要保留时间或偏移的时间戳列。

CacheSQLClockTimeMicros表达一天内的SQL TIME钟面值，不转换时区；实际SQL文本及缓存字符串身份都先向下截断至微秒。
小数使用无、三位或六位表达；零值time.Time代表合法午夜00:00:00，NULL须用Nullable/nil显式表达。
同一钟面时间的日期或时区不同不改变身份，小时范围始终为00至23，不表达负时长、超过一天的时长或闰秒。
SQL须使用TIME类型或明确转换；需要日期、瞬间或偏移的查询应选择相应参数类型。

NewCacheSQLJSONValue接收本包已冻结的CacheArg标量、列表或对象，固定原材料，不调用任意JSON、文本或Valuer方法。
调用方传入返回的CacheSQLJSONValue值；它不实现driver.Valuer，只能由显式CacheSQLJSON声明转换为SQL文本。
对象成员沿CacheObjectArg的固定顺序，数字保留既有整数与有限浮点JSON语义，所有结构仍受既有单值预算约束。
JSON null是正文为null的JSON值，不能代替SQL NULL；CacheSQLJSON与Nullable同时声明会整体拒绝，nil及零值句柄也拒绝。
这是为了避免两种不同数据库值共享null摘要；需要SQL NULL的查询应使用独立参数合同与命名空间。
宿主SQL须显式选择数据库的JSON类型转换；普通文本声明仍把JSON外观视为文本，不根据正文自动推断类型。

每个身份仍使用前述共享JSON合同，字节切片编码为整数数组，文本、空数组与null各不相同。
单参数JSON最多1MiB，完整列表累计最多4MiB，复用同一值仍逐位置计量；
所有后项与累计预算通过后才分配正文副本，失败不交付半组SQL参数或部分身份。
声明无效使用ErrCacheSQLBindingInvalid，数量、类型或可空性不成立使用ErrCacheSQLBindingType，
容量及文本语义保留原CacheArg拒绝类别，不格式化实际值。

参数组的Values()交付规范SQL值的独立列表及逐项字节副本，HashKey(finalSQL)只从同一私有快照生成字段。
修改交付列表、原输入或字节副本不能改变后续Values或HashKey；普通格式化和JSON不展开声明、值或摘要。
适配器必须执行同一快照的规范值和最终SQL，不能把该身份与另一份业务参数混合使用。
本接口不执行SQL或缓存，不授予来源、事务或租户权限，也不自动为查询启用参数化缓存。

NewCacheSQLSuffix(bindings, template)把显式后缀固定到原参数声明，按prepared位置使用{p0}、{p1}等名称。
构造时拒绝未知位置、非规范位置名称及字节数组引用；模板语法、引用数量和字节预算沿显式后缀合同。
JSON声明可引用，但实际JSON值必须为标量，数组或对象在HashKey时拒绝；Nullable值仍保留原null标量文本。
计划的HashKey(finalSQL, arguments)只接受由原bindings.Bind生成的同一参数组，即使另一声明类型和内容完全相同也拒绝。
公开bindings或计划变量重赋不改绑已构造计划；构造和生成字段都不执行SQL、缓存或任意宿主转换。
模板不自动补入未引用位置，不能因此省略影响结果的身份；标量分隔歧义、可空文本与同文null等仍须由受信模板及业务合同避免。
本入口提供显式接线材料，已有CachedQuery继续使用默认完整参数摘要，未自动启用后缀。

## 强类型缓存 codec

NewCacheCodec 接收 CacheCodecConfig，明确一个查询结果类型的 Encode、Decode 及可选 NeedsRewrite
回调。MaxBytes 必须为 1 至 MaxCacheCodecBytes 即 16MiB。声明冻结回调引用和上限，修改原配置
不改变 codec；闭包捕获的业务状态、并发安全和实际类型语义仍由宿主负责。零值或空 codec 拒绝调用，
默认格式化不展开宿主实现。本包不选择默认 JSON 或二进制格式，不安装全局 codec。
每次调用在进入宿主逻辑前保留原声明；回调中重新赋值公开 codec 句柄不会改变这一次调用的容量、
编码器、解码器或回写策略。

Encode 同步调用业务编码器，检查实际返回错误、原取消状态与字节上限后交付独立副本。空编码合法，
不表示缓存未命中。回调返回的材料超限时拒绝交付；这个上限不限制宿主回调内部的对象图、计算或
分配，宿主仍须选择与业务结果容量匹配的编码器。

Decode 在调用业务解码器前检查原字节长度，再提供独立副本；解码器可以消费自己的缓冲，不改变
调用方原文。只有解码成功且原调用仍有效时才进入 NeedsRewrite，后者收到另一份未经解码器改写的
原文副本。未配置时回写建议为 false；任一阶段失败都返回结果零值与 false。回写建议本身不执行
缓存写入，也不表示数据库已经提交。输入字节上限不限制解码后的业务对象图，宿主解码器仍须约束
字段数量、集合规模与其它业务容量。

所有回调共用原 context，不刷新期限或派生脱离调用的后台工作。入口已经取消时不调用宿主；执行中
取消仍等待回调和其 defer 实际退出，再交付取消事实。回调自身应协作处理 context 并设置必要的
I/O 期限；本包不强制终止任意宿主代码。panic 和 Goexit 保持原语义，不转成成功或自动重试。

回调阶段失败可通过 ErrCacheCodecFailed 及 errors.Is 读取原原因与取消；默认错误格式只包含固定
阶段，不展开缓存或宿主错误正文。解包后的原原因需由业务处理和脱敏。超限使用
ErrCacheCodecCapacity，声明、零值及空 context 使用 ErrCacheCodecInvalid。这里的结果只表示
编解码是否成功，不执行查询、读写缓存、失效或加载回退，也不撤销宿主回调的外部副作用。

## 固定缓存失效目录

`NewMapperCacheCatalog(metadata)`冻结启动期MapperCacheMetadata，明确Namespace、HasCachedQuery、
ClearAlso及ClearWhen，不按运行期请求扩张目录。空目录合法，同一命名空间不能重复声明，
正向及反向引用必须属于这份完整目录；名称为非空UTF8，按原字节区分且不做裁剪或规范化。

| 预算 | 上限 |
| --- | --- |
| 命名空间数量 | 1024 |
| 每个完整命名空间 | 256字节 |
| ClearAlso和ClearWhen引用槽合计 | 16384，重复引用同样计量 |
| 全部名称和引用的原UTF8字节合计 | 4MiB，重复出现逐次计量 |

`ClearTargets(namespace, flushReferences)`只接受原目录中的发起命名空间。
false时只返回当前命名空间；true时合并当前声明的ClearAlso，以及直接声明ClearWhen包含当前名称的命名空间。
结果去重并按原UTF8字节排序，不继续沿新增目标递归展开；循环、自引用或重复边均不会放大为传递闭包。
返回列表和Metadata副本可由调用者修改，不改变原图，并发读取无需改变目录或窗口。
非法、重复或目录外声明及请求使用ErrMapperCacheCatalogInvalid，整份规模超限使用ErrMapperCacheCatalogCapacity。

RequiresL2报告是否存在HasCachedQuery声明，供宿主在开放业务前核对后端是否已安装且符合实际生命周期。
该标记不检查缓存连接、就绪或准入，命名空间也不充当SQL来源或租户授权凭证。
本入口只计算计划，不执行删除、登记AfterCommit或确认提交结果；
后续实际清理仍须使用原事务的成功提交事实、原缓存句柄及真实排干责任。
它不提供持久失效投递、跨进程顺序或在途loader的回写栅栏。

## 具名缓存协议头与历史读取

`NewVersionedCacheCodec[T](config)`返回同样的强类型CacheCodec，当前写入格式为：

```text
namapper:codec:v1:<name>:<payload>
```

Name为当前payload编码名称，Primary提供实际编码和解码；名称须为1至64字节ASCII字母、
数字、点、横线或下划线。MaxBytes限制头部与payload的完整长度，不能只按payload计量。
NamedFallbacks最多16项，使用NamedCacheCodec声明历史名称及原codec，禁止重复或使用当前名称。
构造时固定原编码器与目录，后续公开句柄、配置切片或context回调不能改绑当前操作。

带当前名称的输入只交给Primary，已登记历史名称交给对应历史codec；
未知名称、未知协议代号或缺失名称分隔符不调用其它解码器，也不能降级为无头格式。
已登记历史格式仍须完整解码成功，随后Decode才返回needsRewrite=true；
当前头部的needsRewrite为false，内部payload codec的NeedsRewrite不会另行运行。
迁移建议由当前外层格式决定，不自动执行Redis写入、刷新TTL或证明数据库提交。

LegacyJSON非nil时提供明确的JSONCacheCodecConfig，按原Go JSON类型映射和字节、深度、节点预算
读取无头数据，成功后建议回写。LegacyJSON为nil时，无头数据仍交给Primary且不建议回写，
不能把关闭JSON回退理解为只接受带头数据。带namapper:codec:前缀的未知协议始终拒绝。
本入口不隐式启用JSON兼容；需要读取原无头JSON时，宿主须显式声明这些预算。
编码名称长度、历史数量和重复声明有明确限制，不能据此推断其它实现接受相同的全部启动声明。

非法声明使用ErrCacheCodecInvalid，完整编码超限使用ErrCacheCodecCapacity；
协议头格式及未知协议或名称分别保留ErrCacheEnvelopeInvalid、ErrCacheEnvelopeUnknown，
解码阶段仍由ErrCacheCodecFailed保留原原因。失败返回零值与false，不将坏值当作缓存未命中，
不自动加载数据库或尝试任意历史codec。原payload与JSON映射继续受前述codec边界约束。

## 有界顺序历史格式读取

NewFallbackCacheCodec接收FallbackCacheCodecConfig，固定MaxBytes、原Primary与最多16个Fallbacks。
只用Primary写入；读取先尝试Primary，失败后按声明顺序尝试历史codec，到首个完整成功即停止。
每个候选得到原材料的独立副本，前一解码器消费输入不能改变后一候选或调用方原文。
当前格式成功时迁移建议为false，历史候选成功时为true；结果与建议来自同一次解码，
不为判定迁移再次运行解码器，也不调用任何候选的NeedsRewrite。
该建议只表示本层历史候选被选中，不继承候选内部的迁移政策，也不自动执行回写。

MaxBytes为完整输入及最终输出的独立字节上限，候选自身上限仍生效。
任一声明缺失或历史候选超过16个使用ErrCacheCodecInvalid，整体字节超限使用ErrCacheCodecCapacity。
全部候选失败时返回零值、false和ErrCacheFallbackFailed，显式解包可按顺序取得每个原失败；
普通错误格式不展开缓存或宿主正文，不运行任意原错误的Error、Is或Unwrap。
原context预算失效后不启动后续候选，panic和Goexit保持原展开语义，等待宿主真实defer结束。

所有候选由宿主显式授权读取同一份数据。目录中的解码器应只执行可重复的格式转换；
拒绝一种格式不撤销该解码器已经产生的外部副作用，也不应由该入口触发数据库或业务写入。
组合的最坏解码路径最多MaxCacheCodecDecodeSteps即256个声明节点：
普通codec计一个节点，顺序回退累加全部候选，具名协议头只计本层及最大的一条候选路径。
复用同一codec仍按出现位置计量；超过预算的构造返回ErrCacheCodecCompositionCapacity。
解码入口为每个声明节点预留两份完整输入，完整输入字节数乘以节点数再乘以二，
不得超过MaxCacheCodecDecodeWorkBytes即64MiB。这包含独立解码及可选回写判定副本的预算；
超过时在任何候选解码前以ErrCacheCodecCompositionCapacity拒绝，空输入不消耗此字节预算。
这些预算也适用于NewVersionedCacheCodec，不限制宿主单个回调内部的计算、对象图或分配。

## 固定缓存事件统计

NewMapperCacheObserver(catalog)按原静态方法目录一次预留每方法十二个计数，不按namespace、字段、SQL或错误扩张状态。
Record(method, event)只接受原目录的方法身份；同名新目录、零值与未知枚举拒绝，不创建额外单元。
空目录合法，最多沿用MaxMapperMethods即1024个固定方法；记录不访问缓存或数据库，不调用宿主代码。

| 事件 | 含义 |
| --- | --- |
| MapperCacheEventBypass | 适配器确认绕过缓存 |
| MapperCacheEventHit | 首次读取命中 |
| MapperCacheEventHitAfterWait | 取得字段许可后复读命中 |
| MapperCacheEventMiss | 适配器确认业务查询未命中缓存 |
| MapperCacheEventLoad | 适配器确认回源加载事实 |
| MapperCacheEventLoadError | 合并加载路径失败 |
| MapperCacheEventPut | 缓存写入确认 |
| MapperCacheEventHashKeyError | 字段身份构造失败 |
| MapperCacheEventGetError | 缓存读取阶段失败 |
| MapperCacheEventDecodeError | 缓存解码失败 |
| MapperCacheEventEncodeError | 缓存编码失败 |
| MapperCacheEventPutError | 缓存写入阶段失败 |

Reader()固定原统计域并只交付Snapshot和目录核验能力；重赋公开observer或目录变量不改变旧读者。
Snapshot按原目录顺序返回独立MapperCacheEventSnapshot，Count(event)读取固定类别；默认格式化不展开原SQL或目录。
每方法内部快照自洽，不同方法不是同一时刻的原子快照。累计溢出时保持uint64最大值与Saturated事实，不环绕。
事件可以共存，一次方法调用可能产生多类事件，不能求和后当作逻辑调用数或数据库尝试数。
核心统计域只记录显式确认的事件，不根据缓存值、错误正文或loader身份自动推断SQL尝试或提交；
实际缓存、事务绕过和指标出口的挂接由执行适配器显式完成，不安装全局默认指标或后台导出任务。

## 独立缓存结构化指标

NewMapperCacheMetricsSource使用MapperCacheMetricsConfig.Reader固定原只读统计域，Limits沿用MapperMetricsLimits。
预算在构造时审计整份目录：每方法十二条事件counter与一条饱和gauge，总数为方法数乘以13。
MaxSeries须为1至1000000，少于整份所需系列时使用ErrMapperMetricsCapacity整体拒绝，不省略零值事件或方法。
空目录合法，WorstCaseSeries为零；指标族描述仍明确，Snapshot不产生虚构方法样本。

| 指标族 | 类型 | 固定标签 |
| --- | --- | --- |
| namapper_cache_events_total | counter，保留原uint64 | method、driver、datasource、operation、event |
| namapper_cache_events_saturated | gauge，0或1 | method、driver、datasource、operation |

标签只来自原静态目录和十二类事件，不含SQL、namespace、字段、参数、异常正文或运行期新名称。
Descriptors返回独立描述；Snapshot(ctx)返回独立样本及标签列表，保留原计数与Saturated事实，不将counter转成浮点。
取消不交付半份样本；原绑定在读取宿主context前固定，重赋公开指标源或读者不改绑当前采集。
每方法内部快照自洽，跨方法不承诺整体原子；事件可以共存，不等于数据库尝试或方法完成次数。
该源独立于原逻辑、数据库和流指标源，不修改其族与系列预算，不接管来源、缓存关闭或HTTP服务。

缓存指标源的Prometheus(ctx, limits)交付Prometheus文本，Content-Type沿用MapperPrometheusContentType。
limits使用MapperPrometheusLimits的独立字节预算，默认1MiB，合法范围1字节至16MiB；系列预算不替代正文预算。
完整两族HELP、TYPE及全部零值系列必须同时满足预算；超限或取消只返回nil与错误，不交付可被误认为完整采集的前缀。
事件counter按原uint64十进制编码，超过2^53也不经过浮点；饱和标记保持0或1。
返回字节独立且以换行结束，修改本次正文不影响后续采集；空目录只输出族声明，不虚构方法样本。
编码在宿主context回调前固定原统计域，不执行I/O或自动挂载HTTP路由。

缓存指标源的Neutral(config)可显式创建MapperMetricsBridge，复用MapperMetricsBridgeConfig的独立目录与标签域预算。
桥只登记原静态方法及十二类事件的完整域；构造不读取实时计数，也不从采样值学习新标签。
每方法十三条系列、两族、每族组合数和标签字节预算都须满足，容量不足整体拒绝。
空缓存源得到空中立目录，不伪造方法或事件；原逻辑、数据库和流指标源的目录与预算保持独立。
Catalog()交付公开目录副本；Snapshot(ctx, limits)保留原uint64 counter、0或1的饱和gauge和固定标签资格。
桥只持有一种原统计域，不接受混合目录身份；公开源、桥或返回目录重赋不改绑已开始的采集。
采集预算、样本标签预算和中立Prometheus文本字节预算分别生效，失败或取消均不交付半份结果。
该桥不记录缓存事件、不执行SQL、不安装全局Reader或HTTP入口，宿主按实际采集方式组合中立目录及快照。

## 有界二级缓存合并加载

`MapperL2Cache`由宿主提供并发安全的同步Get、Put、Evict及ClearKey，
处理包含后端、来源和业务授权域的命名空间及SQL绑定派生的字段。
`NewSingleFlightMapperL2Cache`包装该后端，在同一进程、同一包装器内合并同字段的未命中。
声明需提供以下完整预算，不创建连接、后台loader或全局默认缓存：

| 配置 | 范围与含义 |
| --- | --- |
| Inner | 有效的宿主缓存实现，由宿主拥有生命周期 |
| MaxInFlight | 1至4096，全部同步调用、等待者与尚未完成的清理票据合计上限 |
| MaxFlights | 1至MaxInFlight，同时保留的不同查询互斥数量 |
| MaxKeyBytes | 1至MaxCacheHashKeyBytes，命名空间与字段的合计字节数 |
| MaxValueBytes | 1至MaxCacheCodecBytes，单次交付或写入的编码上限 |

需为同一进程提供默认二级缓存时，宿主可使用 InstallDefaultMapperL2Cache 安装已准备的缓存，或交由[应用默认 L2](../napp/README.md#mapper-默认-redis-l2)装配。成功返回的 MapperCacheOwner 持有本代撤销与排干责任，重复安装会失败。Mapper 构造时解析默认值并固定原代。StopAdmission 同步关闭旧句柄的准入并撤下自己的入口，Close 等待已接纳的同步后端、加载和清理工作真实结束，宿主随后才能释放原后端。

GetOrLoad接收原context、命名空间、字段、可选毫秒TTL及同步loader，返回MapperCacheLoad：

| State | 业务事实 |
| --- | --- |
| MapperCacheHit | 首次读取即命中，未进入互斥表 |
| MapperCacheHitAfterWait | 取得字段许可后复读命中，没有执行本调用loader |
| MapperCacheLoaded | 本调用复读仍未命中，loader及缓存写入均确认完成 |

GetOrLoadOptional使用相同原预算、容量、TTL政策及互斥表，loader额外返回found事实。
found为false且没有错误时，编码必须为空；返回MapperCacheAbsent与空Bytes，不调用Put，也不进行负缓存。
后续调用或同字段等待者仍复读缓存并执行自己的loader，不能沿用前一调用的业务缺失结论。
found为true时空编码仍是可写入及命中的真实值；false同时返回非空编码使用ErrMapperCacheInvalid拒绝。
loader错误仍是错误，原预算失效也不能发布确认缺失；这些情况均不转换为MapperCacheAbsent。
普通GetOrLoad保持原三种成功状态，不会把空编码当作业务缺失。

GetOrLoadOptionalWithReport在相同执行与排干合同上额外交付MapperCacheLoadReport，不增加重试或后端调用。
Stage使用固定MapperCacheStage枚举，区分Admission、TTL、Read、Flight、Wait、Loader、Value、Write、Complete和Validate；
零值不代表已执行，只有无错误完成才使用Complete。首次或复读的后端错误属于Read；实际读回编码超过容量属于Value。
Flight表示不同查询互斥表的容量拒绝，Admission表示入口无效、关闭、总容量或入口预算拒绝，不能混为缓存未命中。
LoaderStarted只描述本次同步loader已经开始；LoaderCompleted表示其正常返回，包括返回错误，不证明SQL成功或提交。
缓存命中和等待后复读命中不继承别人的loader事实。确认缺失可由MapperCacheAbsent与Complete共同识别。
报告不持有原context、错误、字段或正文；原错误按原优先级直接返回，不调用其格式化或匹配方法来推断阶段。
调用者不得仅因写入或编码失败重复已开始的数据库操作；报告本身不授予重试、绕过准入或数据库提交资格。

`GetOrLoadOptionalValidatedWithReport`在同一同步责任内增加非nil候选校验。
首读及取得字段许可后的复读，只要后端确认命中且原字节预算成立，都会把独立候选副本交给validate；
回调不得递归等待同一包装器的同字段。候选接受才按命中返回，false且无错误按未命中继续原加载流程，
不主动删除候选、不向其它调用广播拒绝；校验错误及异常不转为未命中或SQL加载。
Validate表示候选校验或其预算复验失败，LoaderStarted/Completed仍只描述本调用的真实loader。

校验在控制锁外同步执行，正文和全部defer退出前保持原active及已取得的字段许可，Close不能提前宣布排干。
回调修改输入不改变后端、其它调用或本次交付编码，校验前后复验原预算，不新增后台任务或重试。
不存在候选时不调用校验器；本次loader新产生的完整值不再次校验，不因候选政策重放已执行的loader。
旧Get、GetOrLoad、GetOrLoadOptional及其报告入口保持原命中语义。
候选校验本身不提供数据库来源资格、事务或跨进程一致性，适配器仍须在原执行域内维护完整门禁。

MapperCacheErrorPolicy为适配器提供明确的冻结政策枚举：零值MapperCacheErrorsStrict与显式MapperCacheErrorsBypass。
核心L2调用仍返回原错误，不自行执行策略、重试SQL或转授来源准入；具体绕过位置由持有原SQL责任的适配器定义。

空编码可命中，通过独立found标记与未命中区分。取得字段许可后必须再次读取，
前一个调用失败时后一个调用使用自身loader重新加载，失败不会被当作共享成功或缓存未命中。
每个调用持有自身原context；等待者取消只退出自身，当前实际回源继续按其自己的预算执行。
返回、写入及TTL各有独立副本，后端修改写入输入不能改变当前业务得到的编码。
TTL的nil、零值及完整uint64均保留，具体过期语义由后端解释。
字节预算限制入口和交付材料，不限制宿主后端或loader内部的分配与计算。

命名空间与字段按真实两段身份隔离，不用分隔符拼接，因此内嵌NUL不会混并不同查询。
同一字段的所有loader必须具有相同数据及授权语义；调用不得在同一包装器内递归等待自身字段。
最后一个真实加载者或等待者退出后回收互斥表项；不同字段超过MaxFlights时立即拒绝，
全部调用超过MaxInFlight时在后端前拒绝。声明或输入无效使用ErrMapperCacheInvalid，
容量或编码上限使用ErrMapperCacheCapacity，关闭后使用ErrMapperCacheClosed。
后端与loader原错误直接返回，错误不会自动触发数据库重试，调用者按自身数据规则处理原材料。

StopAdmission先关闭旧句柄的新调用准入，已接纳调用仍可完成写回。
Close(ctx)等待真实后端、loader、清理票据、defer及终态诊断退出；超时保留关闭态与实际在途责任，可再次观察。
Snapshot报告Closed、Drained、InFlight及Flights，InFlight包含尚未执行或撤销的清理票据；不输出缓存身份，也不将等待者计为SQL尝试。
包装器不调用后端Close，宿主须先确认排干，再释放依赖。
初始化、关闭准入、排干及故障恢复通过nalog.For("namapper-core")观察，
拒绝与失败使用六个固定限频类别，不输出命名空间、SQL、缓存正文或原始错误，保留原任务身份。

该入口不自动接入typed Mapper，不提供跨进程互斥、事务门禁、提交后失效或加载代际栅栏。
Evict和ClearKey只透传后端删除，正在执行的loader仍可能随后写回；
需要严格失效顺序时须另行提供原事务及可撤销写回权威。

## 有界完整批次清理

`SingleFlightMapperL2Cache.ClearKeys(ctx, keys)`在一次原准入内顺序清理完整列表，
最多1024项且命名空间累计最多4MiB，每项非空并满足该owner的MaxKeyBytes。
有效批次先完成全参数预检与复制，再检查context预算或调用后端；非法后项不会留下已经删除的半批目标。
重复项按原顺序逐次调用和计量，不自动去重；可直接使用固定目录ClearTargets已经去重的输出。
空列表合法且不调用后端，关闭或容量门禁仍按一次调用检查。

单目标返回错误后继续其它目标，最终保留首个原错误，不调用原错误的Error、Is或Unwrap。
原context预算失效时停止未开始的目标；已经确认的SDK结果保留，后续取消不改写这些事实。
返回MapperCacheClearReport：

| 字段 | 业务事实 |
| --- | --- |
| Requested | 完整预检后固定的目标项数，包含重复项 |
| Attempted | 已实际进入后端的清理调用数 |
| Confirmed | 后端确认成功数，包含目标本来已经缺失的情况 |
| Failed | 后端明确返回错误或结果未确认的调用数，不证明远端未删除 |
| Skipped | 尚未调用后端的目标数 |
| Interrupted | 原context预算实际阻止了准入或继续执行 |

全批共享一次真实在途责任；已接纳后StopAdmission不会截断余项，
Close等待正在执行的SDK、defer、全部余项及终态诊断退出，等待超时不释放依赖。
取消或部分失败不回滚已经确认的清理，也不自动重试失败目标。
它不登记AfterCommit、不提供跨命名空间事务、持久投递或在途回源写回栅栏。
命名空间完整授权及与实际事务成功提交的关联仍由调用方负责。

## 可执行或撤销的清理票据

`SingleFlightMapperL2Cache.ReserveClear(ctx, keys)`按完整批次的预算预检并冻结目标，
在当前准入开放时占用一次MaxInFlight容量，返回MapperCacheClearReservation。
预留不调用后端、不创建goroutine，也不自动登记事务回调。
票据只能被Execute或Cancel消费一次，复制句柄不增加执行权。

Execute(ctx)在执行者的原预算内运行完整清理，报告语义与ClearKeys相同；
已经预留的工作可在StopAdmission后执行，无需重新取得关闭门禁。
事务适配器必须在确认提交后传入原提交回调context，不能刷新执行期限。
Cancel只撤销尚未执行的票据，不进行删除；已经开始执行时返回false，
不取消SDK或提前归还其真实责任。回滚、提交未确认及登记失败都须显式撤销尚未执行的票据。

Wait(ctx)只观察最终报告及原因，观察超时不会执行、撤销或释放票据。
完成后可重复观察；取消观察预算与终态同时存在时，已可观察的终态优先。
已消费票据的Execute返回ErrMapperCacheClearUsed，撤销后的Wait返回ErrMapperCacheClearCancelled。
执行发生panic或Goexit时保持原展开语义，真实defer及诊断退出后，Wait以ErrMapperCacheClearAbnormal报告已尝试事实。

获得票据者必须负责执行或撤销。遗忘票据会持续占用容量并阻止Close排干，
关闭等待超时不回收票据；应先让原事务完成裁决，再确认缓存排干，最后释放借用的后端。
该票据不证明事务已提交，不授予命名空间权限，不提供持久投递、跨键事务或在途回填栅栏。

## Redis Hash二级缓存

`NewRedisMapperL2Cache(config)`借用原redis.Cmdable，返回上述有界SingleFlightMapperL2Cache。
RedisMapperL2CacheConfig显式提供Client、TTLPolicy及MaxInFlight、MaxFlights、MaxKeyBytes、MaxValueBytes，
不创建连接，不改写SDK超时或重试设置，不取得客户端Close权，也不自动安装到typed Mapper或应用资源。
调用方传入的完整命名空间直接作为Hash键，查询字段直接作为Hash field，不自动追加来源或租户。
必须由宿主在命名空间中隔离授权域、后端与数据来源。

| TTLPolicy | 正TTL行为 |
| --- | --- |
| RedisMapperFieldTTLOnly | 只接受字段级过期，字段命令不可用时拒绝并撤下本次字段 |
| RedisMapperFieldTTLWithKeyFallback | 优先字段级过期；仅明确识别命令不支持时允许对整个Hash设置期限 |

TTLPolicy必须显式选择，零值拒绝。Put及GetOrLoad的非nil TTL须为1毫秒至365天，
非法值在Redis命令或loader之前拒绝，即使GetOrLoad可能命中也须先提供合法声明。
nil TTL执行普通HSET，不设置新期限；HSET取消目标字段原有的字段期限，但不会取消已有整键TTL。
Get只有真实nil回复才未命中，空字节仍为命中；网络、权限或类型错误直接返回，不自动回源数据库。
Evict映射HDEL，ClearKey映射DEL，后者会删除该命名空间全部查询结果。

正TTL的写值、设置期限及失败时撤下字段由同一服务端脚本执行。
脚本在写入前先检查HSET及HDEL权限，过期失败后删除本次字段；
这不恢复被覆盖的旧字段，也不证明网络失败时远端没有生效，不能据此重跑业务SQL。
字段命令的权限拒绝等其它错误不允许转成整键回退。
整键回退识别unknown command、unsupported command及ERR Unknown Redis command开头的脚本命令缺失回复，
不从客户端任意错误正文推断字段能力。
整键回退会更新整个Hash的期限，可能让其它字段提前过期或延长存活；
只有业务允许共享该期限时才能选择该政策，不能将其当作字段TTL能力。

开放业务前可显式调用`AssertRedisMapperHashFieldTTL(ctx, client)`。
它在随机隔离键上检查HPEXPIRE、HPTTL及PTTL，要求字段剩余期限为正且Hash没有整键期限，
读取与清理在同一脚本完成。已有探针键拒绝且不修改，读取权限不足也不能跳过清理。
探测需要脚本权限检查及EXISTS、HSET、HPEXPIRE、HPTTL、PTTL、DEL相关权限；
成功只证明本次实际路由节点与探针键，不证明其它分片、业务键权限或后续可用性。
该探测是独立同步启动调用，不计入缓存owner的Snapshot，宿主须等它实际退出再关闭客户端。

原包装器继续覆盖真实SDK、loader和终态诊断责任，等待超时不提前释放已接纳调用。
先停止使用者并确认cache.Close排干，再关闭宿主客户端。
该后端不提供Redis集群所有分片的自动能力审计、跨进程加载互斥、提交后失效或在途回填栅栏。

## JSON缓存格式

NewJSONCacheCodec[T] 提供显式的 Go JSON 映射，返回同样的 CacheCodec[T]，不安装全局默认 codec。
构造必须声明 JSONCacheCodecConfig 的三个正上限：

| 配置 | 上限与含义 |
| --- | --- |
| MaxBytes | 1 至 MaxCacheCodecBytes，即 16MiB，限制实际交付编码与解码输入 |
| MaxDepth | 1 至 MaxJSONCacheDepth，即 128 层容器；根对象或数组计第一层，标量不增加容器层 |
| MaxNodes | 1 至 MaxJSONCacheNodes，即 1048576，根值、每个子值和对象成员名各计一个节点 |

```go
codec, err := namapper_core.NewJSONCacheCodec[Account](namapper_core.JSONCacheCodecConfig{
    MaxBytes: 1 << 20,
    MaxDepth: 16,
    MaxNodes: 65536,
})
```

Encode 使用 encoding/json 的类型规则，检查实际编码大小和形状后交付独立字节。标准库或宿主方法
可能先构建完整编码，字节上限不限制其内部计算、临时分配或业务对象图。Decode 先限制输入字节，
再完整验证唯一 JSON 值，最后才调用具体类型的解码方法；非法 UTF8、孤立 UTF16 代理项、重复对象
成员、尾随内容和超量形状不会进入宿主 UnmarshalJSON。成员名按解码后的完整字符串判重，
`a` 与 `\u0061` 相同，不做大小写折叠或 Unicode 归一。

三个上限在构造时冻结，原配置或公开句柄重新赋值不切换正在执行的合同。编解码沿用原 context，
等待标准库及宿主方法的真实退出，不另起后台工作提前返回。没有旧格式回写策略，Decode 的回写
建议始终为 false；需要其它格式或迁移策略时使用显式 NewCacheCodec。

本入口使用 Go 的 JSON 类型合同，跨进程使用方须明确声明同一业务结构：

| Go 类型或行为 | JSON合同 |
| --- | --- |
| 明确的整数类型 | 按目标位宽读取，不通过 float64 中转；超出目标范围失败 |
| any 中的数字 | 使用 json.Number 保留数字字面量，业务自行选择数值范围和转换 |
| []byte | 编码为 base64 字符串；不自动改写成其它端可能使用的数值字节数组 |
| nil 与空切片 | 分别编码为 null 与 []，不能由 JSON 格式推断二者业务等价 |
| 结构字段与 null | 沿用 encoding/json 的字段匹配、缺省、omitempty 和空值规则，不推断必填字段或其它语言的反序列化约束 |
| 字符串 | 沿用标准 JSON 的转义及非法 Go 字符串替换规则；需要无损任意字节时使用适当的二进制映射或显式 codec |
| NaN 与无穷大 | Go JSON 编码拒绝，不自动变成 null |

UseNumber 保留语法合法的数字，不把动态数字强制限定到 IEEE 浮点范围；其它读取端可能有更窄的
数字范围。对象重复成员直接拒绝，也不会采用某些读取端的覆盖规则。这些检查不替代业务字段验证。
宿主自定义 JSON 或文本方法仍负责自己的语义、并发和阻塞收敛。

结果 JSON 不要求字段顺序、HTML 或 Unicode 转义与其它编码器逐字节相同，不替代缓存参数身份。
字段类型、空值和缺省规则一致时可以共享结果值；任意结构体、字节字段或自定义序列化不因此获得
自动互通保证。这里不存取缓存、不回源数据库、不自动回写，也不把解码失败转成缓存未命中。

声明失败使用 ErrCacheCodecInvalid，字节超限使用 ErrCacheCodecCapacity，JSON 语义拒绝使用
ErrJSONCacheInvalid，深度或节点超限使用 ErrJSONCacheCapacity。阶段失败仍由 ErrCacheCodecFailed
保留原因，普通错误格式不含缓存正文；解包后业务需按实际材料脱敏。

## 静态方法目录

NewMapperMethodCatalog 冻结启动时的 MapperMethodConfig 列表。每项包含 Method、Mapper、Driver、
Datasource、Operation、TxMode 与 SQLTemplate。同一 Method 只能声明一次，更换数据源或 SQL
不能覆盖原方法身份。整批通过后才交付目录；空目录合法，目录零值和空指针不能查找或枚举。

| 声明 | 合同 |
| --- | --- |
| Method | 最多 MaxMapperMethodNameBytes 即 256 字节，由原 Mapper 加 :: 或点及普通 ASCII 方法名组成 |
| 方法末段 | 最多 MaxMapperMethodLeafBytes 即 64 字节，首字母或下划线，后续允许数字 |
| Mapper | 1 至 MaxMapperNameBytes 即 192 字节，允许字母、数字、下划线、点、连字符、斜杠和冒号 |
| Datasource | 1 至 128 字节，允许字母、数字、下划线、点和连字符，与命名 SQL 来源的名称规则一致 |
| Driver | mysql、postgresql、sqlite |
| Operation | query、stream、insert、update、delete、execute |
| TxMode | auto、mandatory、never |
| SQLTemplate | 合法 UTF8 且无 NUL，每项最多 MaxSQLBytes，允许空模板；目录内合计最多 MaxMapperCatalogSQLBytes 即 16MiB |
| MaxMapperMethods | 每个目录最多 1024 项，声明顺序固定 |

名称区分大小写，不裁剪或规范化。Lookup 只取得原目录中的方法，不创建未知名称；Methods 交付
独立的句柄列表，Slot 是该目录内的固定零基位置。相同名称在不同目录中仍是不同句柄，槽位不是
跨目录身份或持久 ID。原声明、返回列表、目录对象或声明视图的重新赋值不改变已取得方法。
方法与目录的默认格式化不展开身份或模板；Description 显式返回声明副本，SQLTemplate 不适合普通日志。

目录可用于在业务 I/O 前选择策略及预留固定观测槽，不按请求、SQL 参数或错误文本增加标签。
这里的 Driver 是声明标签，Datasource 仅是配置名称，都不证明实际驱动、来源代际、借用资格或执行
权限；TxMode 也不自行创建或加入事务。宿主 adapter 必须把真实执行路径绑定到相应声明。
模板没有经过 SQL 渲染或语法审核，目录不选择数据源、不执行 SQL、不安装全局目录，也不自动采集指标。

## 逻辑调用观测

NewMapperCallObserver 为一个冻结目录预留固定方法单元。ObserveMapperCall 接收原 context、观测域、
原目录中的 MapperMethod 及同步业务正文，返回正文的原结果和错误；同名方法或相同槽位不能加入
另一目录的观测域。观测域和目录互相独立，不修改静态声明，不安装全局指标或启动后台任务。

ObserveMapperCallWithGuard 额外接收必填同步资格检查，在普通 context 取消预检之前执行。
适配器可先保留原事务中的禁止调用，再处理已经取消的子预算，不能用取消跳过控制域保护。
guard 只检查并保留资格拒绝，不执行业务 SQL 或取得外部资源；其拒绝、真实 defer、panic 和 Goexit
都在同一逻辑寿命内。资格失败不执行正文，原错误按固定终态分类；通过后仍使用原 context 进行
取消预检，不刷新预算。目录、容量或参数无效时也不调用 guard。本包不自行判断事务或来源资格。

ObserveMapperCallWithOutcome 面向已经承担真实资源责任的适配器，接收原 observer、method 和
`func(*MapperCallScope) (T, MapperCallOutcome, error)`。本入口不接收或预检 context，也不调用原错误的
Error、Is 或 Unwrap；资格、取消与失败保护必须由适配器在自己的真实执行域内完成，再提交固定终态。
正常返回的业务值和原错误引用保持原样，未知终态仅按 MapperCallError 计数，不改写业务返回。
这是显式观察事实，不授予数据库、事务或执行资格，也不会从错误正文推断成功、提交或重试安全性。
正文仍须等全部同步工作和 defer 实际退出；异常 panic 原值继续传播，Goexit 归取消，迟到路径更新拒绝。
该入口使用相同静态方法单元、在途上限、固定延迟分布与饱和计数，不按请求或错误材料扩展维度。

正文开始前占用一个在途数，默认路径为 MapperCallPreExecution。正文通过 MapperCallScope.SetPath
选择 MapperCallCache、MapperCallDatabase 或 MapperCallPreExecution，最终一次有效选择决定逻辑
归属；未知领域值拒绝。正文及其 defer 全部退出后封闭作用域、发布唯一终态并归还在途数，迟到
SetPath 返回 ErrMapperCallClosed。正文必须等待自己的子工作结束，本入口不监督逃逸的后台任务。

| 终态 | 判定 |
| --- | --- |
| MapperCallOK | 正文返回 nil 错误，保留明确成功；原 context 在执行中取消不会把已成功结果改成失败 |
| MapperCallNotFound | 错误链匹配 ErrMapperNotFound，未找到与成功共用耗时累计类别 |
| MapperCallError | 其它显式错误，完整保留原错误 |
| MapperCallCancelled | 入口已取消、错误链匹配 context 取消或期限，或正文通过 Goexit 退出 |
| MapperCallPanic | 资格检查、context 预检、正文或错误分类展开，记录后继续传播原 panic 值，包括 panic(nil) |

错误同时携带取消与未找到时优先记录取消。入口已经取消时不调用正文，仍记录一次执行前取消；
执行中取消不会另起 goroutine 提前返回或归还在途数。异常收尾只更新有限计数，不输出日志、调用
业务 observer 或发送通知。业务结果不因日志级别、慢阈值或通知开关改变。

Snapshot 按目录顺序交付独立视图，每个方法包含 Open、三种路径乘五种终态的 Completed，以及
成功、失败、取消三个 Durations 累计单元。Count 可用固定枚举读取完成量；Durations 的顺序为
成功、失败、取消，每项包含 Count、Nanoseconds、Buckets 和 Saturated。耗时使用单调时钟覆盖正文及 defer，
不含最终计数单元发布的等待；累计超过 uint64 时保持最大值并设置饱和标记，不环绕。
单个方法快照内部自洽，不同方法并非同一时刻的整体原子视图，修改快照不会改写原计数。

每类耗时预留 MapperCallBucketCount 即 16 个非累积桶，MapperCallLatencyBounds 返回十五个有限
上界的独立副本：0.5、1、2.5、5、10、25、50、100、250、500 毫秒，1、2.5、5、10、30 秒。
边界相等归入该有限桶，超过 30 秒进入最后一个无限桶，零耗时进入第一个桶。一次观察只增加一个
桶，累计出口可自行求前缀和；桶、总量与次数都保留饱和事实，不通过配置或请求动态扩张桶数量。
Nanoseconds 保留每次单调观察的完整纳秒后再累计，不先把每次时长截成微秒。

这是逻辑方法指标。SetPath 只描述由 adapter 明确选择的逻辑路径，选择 Database 不证明执行过 SQL，
也不增加物理数据库操作、行数或流指标；缓存命中不会因此伪造数据库访问。本入口不自动包裹已有
DAO、不确认来源资格；协议文本由指标源单独编码，网络出口由宿主管理。物理 SQL 与连接等待的独立边界
仍须由数据库 adapter 管理，SQLTemplate 不作为动态指标标签。

## 数据库尝试观测

NewMapperDatabaseObserver 为同一冻结目录预留独立的数据库单元。ObserveMapperDatabase 围绕 adapter
真正受理的同步尝试运行，action 返回业务值、MapperDatabaseCompletion 和原错误。Completion 包含
固定 Outcome 与确认 Rows；本包不执行 SQL、不验证来源资格，也不通过逻辑 SetPath 自动增加计数。
已有 MySQL 适配器会接入自己的固定观测域，应用无需重复包裹其方法。

入口已经取消时不进入 action，也不产生数据库尝试。原目录资格确认后保留私有状态，宿主重新赋值
公开 observer 不会改变本次责任。action 的真实工作及 defer 全部退出后才记录完成；执行中取消不会
提前返回，明确成功仍保留成功。当前栈的 panic 记录后继续传播原值，Goexit 在真实展开后记录取消。

固定分类如下，错误正文、数据库码和约束名不成为标签：

| 固定标签 | 含义 |
| --- | --- |
| ok、not_found | 完整成功或正常未命中，延迟归入成功 |
| constraint、database | 数据库约束拒绝或其它服务器错误 |
| configuration、invalid_argument | 驱动配置不成立或执行参数/容量约束拒绝 |
| io、tls、protocol | 通信、TLS 或协议失败 |
| encode、decode、schema、driver | 参数编码、结果映射、列结构或驱动失败 |
| cancelled、panic、other | 取消、当前栈展开或未归类原因 |

adapter 必须在类型擦除前依据实际结构证据提供分类，本包不读取任意错误正文。无效分类、正常返回时
声称 panic、或与 nil/非 nil 错误矛盾的完成材料归入 other，原业务值和错误保持不变。panic 终态由实际
当前栈展开产生。Rows 只累加 ok 且无错误的完整结果；未命中、失败、取消与异常不累加部分结果。

Snapshot 按目录交付 MapperDatabaseSnapshot：Open、十六类 Completed、确认 Rows、三类 Durations
和 Saturated。Count 按固定枚举读取完成量。延迟类别顺序仍为成功、失败、取消，沿用相同的十五个
有限上界及无限桶、完整纳秒累计和饱和规则；计数、行数与延迟在同一方法锁内发布，快照可以独立修改。
不同方法以及逻辑/数据库两个观测域不承诺同一瞬间的原子视图。

ObserveMapperDatabaseWithReport与ObserveMapperDatabase使用相同执行边界，额外交付独立
MapperDatabaseReport：Observed、原Method、最终Outcome、确认Rows、Duration、Slow及
SlowThresholdMilliseconds。Duration取自本次累计使用的同一个单调完成时刻，保留完整纳秒；
并发下无需用前后快照相减来猜测某次调用。累计与在途归还先于报告交付，修改报告不改变原观察域。
入口身份、容量或取消预检拒绝时报告为零，Observed为false；真实失败仍有报告及原错误。
panic和Goexit沿原栈退出，只发布原累计终态，不承诺正常返回报告或额外回调。
stream方法的此报告Duration包含消费者，Slow始终为false，流慢日志应使用独立流报告的Active。

ObserveMapperDatabaseIntoReport(ctx, observer, method, report, action)接受非nil的独占报告位置。
入口先清零，实际正文及defer结束并发布累计后写入原Method及同一完成时刻的全部事实。
panic原值继续传播，Goexit仍展开；调用方的外层defer可在此时读取panic或cancelled报告，
不需要重新计时、相减累计或额外observer回调。输出位置在调用及异常展开实际退出前不可并发访问，
也不能被其它调用共享；它是同步交付位置，不能据此轮询运行进度。入口拒绝不会保留旧报告。

耗时范围由 adapter 的实际尝试边界决定，应包含其 Rows、Stmt、宿主映射与关闭责任。它表示客户端
占用时间，不等于服务器纯执行时间、网络发送次数、扫描总行数或外层事务提交证据。数据库适配器应在
故障分类访问宿主错误方法前保留必要的事务保护，并自行管理连接等待与来源门禁。

## 冻结慢执行阈值

默认数据库与流观察使用1000毫秒阈值。NewMapperSlowThresholds接收原目录和
MapperSlowThresholdConfig：DefaultMilliseconds为统一阈值，Methods按精确Method覆盖Milliseconds。
默认及覆盖值都必须为1至300000毫秒，未知方法、重复覆盖或覆盖数量超过目录容量整体拒绝。
DefaultMapperSlowThresholdConfig提供1000毫秒基线，配置对象在构造后改变不影响冻结值。

阈值只绑定原Catalog，名称相同的新目录不能借用旧策略。Milliseconds按原MapperMethod读取值，
IsSlow直接比较原始time.Duration与毫秒阈值，达到阈值即命中，不截断为整数毫秒；负时长拒绝。
`thresholds.Values(catalog)` 可在独立适配器启动时完整读取原目录槽顺序的阈值副本。
它要求策略绑定的原目录身份，句柄副本合法，同名新目录及nil/零策略拒绝，空目录也执行同一身份核对。
返回列表可以独立持有或修改，不改变原策略；显式无效策略不能通过空列表或默认值继续生效。
NewMapperDatabaseObserverWithSlowThresholds和NewMapperStreamObserverWithSlowThresholds接受可选冻结
集合，nil使用默认，非nil零值或目录不符拒绝，已经生效的观察域不受公开策略句柄重新赋值影响。

MapperDatabaseSnapshot和MapperStreamSnapshot都含Slow与SlowThresholdMilliseconds。普通查询与命令
在数据库真实终态按完整客户端执行范围计慢，包括读取、映射、关闭和同步分类；失败、取消、异常
仍可以命中慢阈值。流的Database范围还包含消费者，因此流的慢计数只发布到Streams，按Active排除
同步消费者及其defer。构造、缓存路径、来源或参数拒绝、未取得普通池连接均没有真实尝试，不增加慢计数。
累计Slow与同方法终态一起发布，溢出饱和，不改变原错误、预算或数据库结果。

这些观察入口只冻结阈值并记录真实执行事实，不直接输出日志或通知。
慢日志许可可用下述独立策略裁决；阈值不充当超时和查询重放政策，指标出口仍须显式接线。

## 固定慢日志许可策略

NewMapperSlowLogPolicy(catalog, thresholds, config)为原静态目录预留每方法独立冷却单元。
thresholds为nil使用1000毫秒；非nil须属于原目录。Thresholds(catalog)交付独立冻结阈值，
让适配器建立数据库和流观察域时与慢日志保持同一门禁，同名新目录或公开句柄重赋不能重新绑定。

NewMapperSlowLogPolicyWithMethods(catalog, thresholds, config, methods)接受完整的方法覆盖表。
methods中的MapperSlowMethodLogConfig包含精确Method和完整Config，未列出的方法使用config；
覆盖不是逐叶patch，宿主应先完成需要的继承。最多原目录方法数，重复、目录外方法或任一非法完整配置
均整体拒绝；即使所有方法被覆盖，默认config仍须合法。构造后修改列表不改变生效策略。
每方法可独立选择启用、级别、冷却、SQL权限和字符预算，阈值仍来自原thresholds。
只有该方法允许SQL时才为其预先清理模板，一个方法的SQL权限与冷却不会传给其它方法。

DefaultMapperSlowLogConfig默认启用、WARN、冷却0、不带SQL、最多2048个SQL字符。
Level只接受slog.LevelInfo、LevelWarn或LevelError，CooldownMilliseconds为0至86400000，
MaxSQLCharacters为128至16384，即使停用或不带SQL也验证完整配置。
显式IncludeSQL时，只从原静态目录预先裁剪模板，Unicode控制字符替换为空格，
按Unicode字符数截断而非字节，不附带任何运行期绑定参数。

```go
config := namapper_core.DefaultMapperSlowLogConfig()
config.CooldownMilliseconds = 60000
policy, err := namapper_core.NewMapperSlowLogPolicy(catalog, thresholds, config)
if err != nil {
    return err
}
decision, err := policy.Decide(method, activeDuration)
if err != nil {
    return err
}
// 适配器仅在decision.Emit时处理日志，且先决定执行错误与慢日志的唯一优先事件。
```

Decide只接收原MapperMethod与非负客户端活跃时长，直接比较原始time.Duration，达到阈值即Slow。
流调用方必须排除消费者处理，取池等待和逻辑缓存耗时不能作为数据库慢执行。
零冷却每次符合条件都允许；正冷却使用政策单调起点的毫秒时刻，同一方法到点才发放一次许可，
并把此前冷却抑制数放入下一次允许的decision.Suppressed。
许可先于日志交给调用方，日志过滤、写入堵塞或失败不重新发放同一窗口，没有定时补发或后台队列。

Snapshot提供Slow、Allowed、Suppressed、PendingSuppressed及Saturated，累计值饱和不回绕。
停用仍可观察慢命中，Allowed为输出许可数，不能解释为日志实际写入或通知送达；
同一方法快照内部自洽，跨方法不承诺同一时刻。Sequence沿许可计数饱和，也不是外部权威凭证。
本入口不裁执行错误和通知的优先级，不写日志、不访问SQL、不创建后台状态，
MySQL与PostgreSQL适配器默认安装该策略，也可显式提供原目录政策；应用可用napp的
[慢日志配置投影](../napp/README.md#mapper慢日志配置投影)从同一快照完成全局、数据源和方法继承后显式绑定。

## 固定执行错误日志许可策略

NewMapperErrorLogPolicy(catalog, config)绑定原静态目录；
NewMapperErrorLogPolicyWithMethods(catalog, config, methods)接收MapperErrorMethodLogConfig完整覆盖表。
默认和每方法Config都须完整合法，目录外、重复或超过原方法数的覆盖整体拒绝。
ValidateCatalog只接受原目录权限；同名新目录和公开句柄重赋不能改变已捕获的政策。

DefaultMapperErrorLogConfig默认启用、ERROR、冷却0、不带SQL、允许结构化数据库代码，
MaxSQLCharacters默认2048。Level只允许WARN或ERROR，冷却上限86400000毫秒，
SQL字符预算128至16384；停用仍校验所有字段。

Decide(method, outcome, databaseCode)只接收固定数据库分类和显式结构化代码，不接收error对象。
正常、未命中、取消及panic不属于ExecutionError。启用的执行错误使Selected为true；
即使冷却令Emit为false，调用方也应保留错误事件优先级，不再为同次失败申请慢日志许可。
错误政策停用时Selected为false，调用方可继续裁决慢执行。来源或参数入口拒绝不是数据库实际尝试，
不能仅为输出错误日志调用本入口。

每方法的16个封闭结果单元独立冷却，最多原方法数乘16，不按错误文本、代码或请求扩展。
零冷却每次允许；正冷却到点允许，下一许可带出此前Suppressed数，没有定时补发或后台队列。
许可在交付前提交，输出过滤、堵塞或失败均不退还窗口；Allowed和Sequence只表示许可事实。
Snapshot按原方法及固定分类排列，Errors在停用时仍累计执行错误命中，
Allowed、Suppressed、PendingSuppressed均饱和不回绕；单元自洽而非全局原子快照。

只有Emit为true时才交付SQL和数据库代码。SQL必须显式IncludeSQL，来自原目录模板，
按Unicode字符截断并替换控制字符，不包含绑定参数。数据库代码须显式结构化证据，
仅允许最多32字节ASCII字母、数字和下划线，其它内容直接省略；IncludeDatabaseCode为false时省略。
调用方必须在保护数据库失败状态后取得这些事实，不应调用任意错误对象的方法取得正文或代码。
本策略不执行日志、数据库、通知或配置装配；[MySQL](../namapper/README.md#执行错误日志)与
[PostgreSQL](../namapper-pgsql/README.md#执行错误日志)适配器默认或显式绑定原政策，并保留原来源及保护责任。

## 显式有界SQL通知策略

NewMapperAlertPolicy(catalog, thresholds, identity, slow, executionError)冻结原方法目录、
原慢阈值、[通知部署身份](../nanotify-core/README.md)和两个具体AlertRoute。
NewMapperAlertPolicyWithMethods接收MapperAlertMethodConfig完整覆盖表；目录外、重复或超量整体拒绝。
ValidateCatalog只接受原目录，公开句柄重新赋值或同名新目录不重绑政策。
ValidateThresholds另外复验同一原目录的全部阈值，避免通知与实际数据库、流及日志的慢定义分离。

DefaultMapperAlertRules返回两路默认停用规则：慢通知warning、60000毫秒冷却，
执行错误通知error、30000毫秒冷却，均不带SQL、模板预算1024字符。
完整默认及覆盖规则即使停用也须满足四种严重度、0至86400000毫秒冷却、128至4096字符模板预算。
零路由表示未接线，不验证渠道客户端或登记全局通知服务。

TryNotify(method, outcome, duration)只接受原方法、固定数据库结果和非负数据库活跃时长。
流调用必须排除消费者时间，不能使用逻辑调用、连接获取或完整流寿命代替。
正常、未命中、取消及panic不属于执行错误；达到原慢阈值时仍可命中慢通知。
已启用且接线的执行错误优先，即使冷却抑制、队列已满或停止，也不补发慢通知；
错误规则停用或未接线时才允许慢规则独立命中。两类通知与日志分别裁决。

每方法一个慢窗口和十六个固定错误窗口，不按请求、错误文本或数据库码增加单元。
零冷却每次允许，正冷却使用单调时钟，到点允许，没有定时补发。
许可先于消息构造，EnqueueFull、EnqueueStopping及未安装default的EnqueueIgnored均消耗冷却。
未匹配、未接线及被抑制时不构造消息、SQL副本或事件ID。

消息四项部署身份冻结，Driver、Datasource、Operation、Method来自原目录，
Duration和Outcome来自显式执行事实，不读取请求context、TraceID、绑定参数或原始错误。
只有获许可且IncludeSQL为true才附带原prepared模板，按Unicode字符有界裁剪并清理控制字符。
ID由实例指纹、墙钟毫秒及进程共享不回绕序号组成；序号耗尽拒绝新消息，
不能据此推断跨进程唯一性或持久去重。Selected与Allowed分别表示候选和冷却许可；
Sequence非零后EnqueueOutcome才是实际TrySend结果。入队不代表渠道送达。

Snapshot按原方法及固定窗口提供Matched、Allowed、Suppressed、Enqueued、Full、Stopping、
Ignored、Invalid、Exhausted和Saturated；计数饱和不回绕，每窗口自洽，跨窗口及队列非原子快照。
本策略只尝试有界队列，不执行Notifier、日志、数据库、后台任务或等待，不取得队列关闭权。
创建策略本身不执行SQL或装配应用配置。[MySQL client](../namapper/README.md#真实终态通知)可通过
ClientConfig.AlertPolicy显式接入真实执行终点；[PostgreSQL client](../namapper-pgsql/README.md#真实终态通知)提供相同入口。

## 独立逐行执行观察

NewMapperStreamObserver按原静态目录预留固定单元，ObserveMapperStream只接受同一原目录中Operation
为stream的方法。它不取得连接或执行取消预检，调用方必须在实际执行已准入后进入，读取、消费及
Rows/Stmt真实关闭退出后才返回。调用方在分类访问宿主错误或context方法前保留必要的事务或连接
失败保护；观察不替代这些控制边界。

正文通过MapperStreamScope.Deliver同步交付每个完整行。每次Deliver先记录行数，首行时立即记录
TimeToFirstRow，再执行消费者及其defer；失败前的交付同样保留。关闭后的Deliver拒绝，忽略无效、
并发交付或消费错误不能把流变成成功。正文没有等待已经进入的消费者就返回时，先封闭准入，再等
消费者真实退出，合并ErrMapperStreamUnjoined；观察期限和取消不提前归还Open。

MapperStreamSnapshot包含Open、五种Completed、Rows、TimeToFirstRow、Lifetimes、Active、Consumers
与Saturated。completed为EOF，stopped为主动停止，两者属于成功；error和panic属于失败，
cancelled属于取消。Lifetimes为整个同步执行占用，Consumers为同步消费者及其defer累计，Active为
二者之差；后者可包含准备、读取、映射、关闭及框架处理，不表示服务器纯SQL时间。三类时长按成功、
失败、取消排列。Active、Consumers及首行沿MapperCallLatencyBounds的十五有限上界及无限桶；
Lifetimes使用独立MapperStreamLifetimeBounds：100毫秒、500毫秒、1秒、2.5秒、5秒、10秒、
30秒、1分钟、5分钟、15分钟、1小时，以及末尾无限桶。MapperCallDuration仍保留十六槽容量，
生命周期只使用前十二槽，末尾四槽保持零。所有时长保留完整纳秒和饱和事实，未饱和累计满足
Lifetimes=Active+Consumers。首行计数在流尚未终止时即可观察，Rows在真实终态发布，包括错误、取消
或异常前已经交付的行，不改变MapperDatabaseObserver只累计完整成功结果的规则。

同一方法的终态、部分行数和时长发布内部自洽，快照独立；不同方法或不同观察域不提供整体原子视图。
原panic值沿调用栈继续传播，Goexit在真实defer退出后记取消。观察不输出日志、不调用宿主错误的
Is、As、Unwrap或Error，不安装全局指标或创建后台任务。此模型服务同步作用域，没有拥有型游标
未poll丢弃事件；构造声明与执行前拒绝不应被适配器伪装成已开始的流。

ObserveMapperStreamWithReport额外返回独立MapperStreamReport，沿同一真实完成时刻交付
Lifetime、Active、Consumer、部分Rows、Outcome、Slow及原阈值，满足Lifetime=Active+Consumer。
HasFirstRow区分无行和首行零时长，TimeToFirstRow沿用首行进入消费者前已发布的原值；
Saturated描述本次行数或时间拆分的饱和，不等于整个方法累计已经饱和。
报告在真实消费、defer与关闭结束且累计发布后才交付，未等待消费仍先排干并保留错误。
入口拒绝报告为零；本入口与原流观察一样不做取消预检，已准入的取消流仍有真实终态。
适配器可将report.Active交给原目录慢日志策略，不应使用包含消费者的Lifetime判定数据库慢执行。

ObserveMapperStreamIntoReport使用同样的独占输出合同，入口清零，先禁止新交付并等待已进入的消费者
及defer真实排干，再发布累计并写报告。正常、错误、panic及Goexit都保留原Method、部分行、
首行、Active和Consumer；外层defer可处理异常报告，panic与Goexit沿原栈传播。
未等待消费者的正文不会提前写完成报告，预算到期也不替代真实退出。

## 有界结构化指标源

仅需逻辑调用观察时，NewMapperCallMetricsSource 接收 MapperCallMetricsConfig 中同一原目录的
Catalog、Calls 和 MapperMetricsLimits，不要求 Database 或 Streams，也不把未观察的其它域补成零值族。
它只输出以下共同合同，标签继续使用固定 method、driver、datasource、operation：

| 指标族 | 额外标签与含义 |
| --- | --- |
| namapper_method_calls_total | 固定 path/outcome，逻辑完成量 |
| namapper_method_duration_seconds | 固定 status，逻辑调用完整客户端时长直方图 |
| namapper_method_in_flight | 尚未实际结束的逻辑调用 gauge |

每方法十五个完成量、三个直方图及一个在途样本，合计十九个结构样本；含有限桶、无限桶和
sum/count 时展开为七十条序列。NewMapperCallMetricsSource 在交付前审核整目录 MaxSeries，
局部方法合法不表示整个目录有足够预算；空目录合法，零值或同名其它目录的 observer 拒绝。
WorstCaseSeries、Descriptors 和 Snapshot 提供独立只读事实，不含 SQL、参数或原错误，
不同方法不承诺同一时刻原子快照。

MapperCallMetricsSource.Prometheus 使用下述相同字节预算、类型、秒单位、累计桶和转义合同，
只交付这三个逻辑族；取消和字节不足没有部分文本。它不发布数据库尝试、行数、慢执行、缓存、
流或未登记调用的替代计数，不取得SQL权限、不安装HTTP路由或后台采集。需要中立采集时可用其 Neutral(config)。
需要完整三域指标时使用下述 MapperMetricsSource。

多个客户端共用一个静态方法目录时，可用 `MapperMetricsSource.ForDatasource` 按精确协议和数据源取得同一观察域的只读投影。投影独立核对展开配额，可隐藏 `namapper_rows_total`，其余累计值仍来自原方法。MySQL 和 PostgreSQL 客户端的 `DatasourceMetrics` 直接交付实际绑定来源的中立读者，供应用合并不同数据源的指标。

仅需独立流观察时，NewMapperStreamMetricsSource 接收 MapperStreamMetricsConfig 中原 Catalog、
Streams 和 Limits，不要求逻辑调用或数据库观察。它只选择 Operation=stream 的原方法，输出
namapper_streams_total、namapper_stream_time_to_first_row_seconds、namapper_stream_lifetime_seconds、
namapper_stream_open、namapper_stream_active_duration_seconds、namapper_stream_consumer_duration_seconds，
以及同一流事实的 namapper_rows_total(kind=returned) 和 namapper_slow_operations_total。
行数保留真实终态前已经进入消费者的部分行，慢计数使用排除消费者的 Active。

每个stream方法十八个结构样本，完整展开为176条序列；MaxSeries在交付前核对全部stream方法，
普通query或写方法不产生零占位。Snapshot、Descriptors、WorstCaseSeries、Prometheus 和 Neutral
均保持原观察身份，不取得SQL权限或创建采集任务。取消、字节或标签预算不足整份拒绝，
不交付前缀。没有stream方法时样本及中立目录为空；直接文本保留八族HELP/TYPE说明。
流专属六族标签为method、driver、datasource及固定outcome/status；行数和慢计数保留operation=stream，
行数另有kind=returned。时长、固定分桶、饱和及整数精度沿用共同指标合同。

NewMapperMetricsSource接收同一原Catalog的Calls、Database、Streams与MapperMetricsLimits。
它先核对原目录身份和整份序列预算，再冻结三个观察域；同名新目录、空观察对象和不足预算整体拒绝，
不按名称拼接计数。MaxSeries必须为1至1000000，DefaultMapperMetricsLimits为100000。
WorstCaseSeries包含所有固定零值系列、直方图有限与无限桶、sum和count；普通方法143条、流方法317条，
不会静默丢弃超预算的方法或终态。空目录可创建，快照为空。

Descriptors交付十四个固定名称及其类型、单位、标签和有限分桶，Snapshot(ctx)只读取原观察并转换
为独立MapperMetricSample，不查询数据库、输出日志、打开端口或创建后台任务。取消不返回半份样本，
公开目录或观察句柄重新赋值不重绑已创建的source，修改描述或样本不会影响下一轮数据。

共同指标包括namapper_method_calls_total、namapper_method_duration_seconds、namapper_method_in_flight、
namapper_db_client_operations_total、namapper_db_client_duration_seconds、namapper_db_client_in_flight、
namapper_rows_total、namapper_slow_operations_total、namapper_streams_total、namapper_stream_time_to_first_row_seconds、
namapper_stream_lifetime_seconds和namapper_stream_open。同步流另提供namapper_stream_active_duration_seconds
与namapper_stream_consumer_duration_seconds，明确区分活跃执行及消费者处理。

普通指标标签为method、driver、datasource、operation及对应固定path/outcome/status/kind；流专属
指标省略operation。所有标签来自原静态目录和封闭枚举，不带SQL、参数、连接串、任务身份或错误正文。
rows的kind为returned或affected；流选择Streams的部分交付和Slow，统一数据库时长对stream选择Active，
原Database占用快照保持包含消费者的语义。stopped是同步主动停止的成功终态，没有拥有型未poll游标丢弃项。

Counter与Gauge在Value中保留完整uint64；Histogram提供非累计Buckets、有限BoundsSeconds、SumSeconds、
Count及饱和标记。时长出口以float64秒表示，精确纳秒仍可从原观察快照读取。普通延迟十五有限上界，
生命周期十一有限上界，Buckets各多一个无限桶；文本出口须自行计算累计前缀，不能把非累计桶直接
当作Prometheus的le值。每个域内方法样本自洽，跨域及跨方法不提供整体原子快照。

这个source提供只读结构化样本和有界Prometheus文本，宿主决定出口和访问边界；当前不自动安装HTTP或OTLP服务，
也不接管napp生命周期。

## 有界Prometheus文本

MapperMetricsSource.Prometheus(ctx, limits)读取原绑定观察域的独立快照，交付Prometheus文本。
MapperPrometheusLimits.MaxBytes必须为1至16MiB；DefaultMapperPrometheusLimits为1MiB。
文本预算独立于MaxSeries：完整目录可以满足序列预算，但因方法名称、标签或数值长度超过文本预算而拒绝。
超限返回ErrMapperPrometheusCapacity和nil，取消返回context错误和nil；不会交付截断的族或桶。
缓冲区底层容量同样不超过MaxBytes，返回字节由调用者独立持有。

每个固定族输出一次HELP和TYPE，随后按原标签顺序输出样本。counter和在途gauge直接编码完整uint64，
不经float64中转；接收端可能另有浮点存储精度限制。非累计直方图转换为饱和前缀和，输出有限le桶、
+Inf桶、sum和count。sum仍是秒单位float64出口值；结构化快照中的Saturated标识不额外展开为文本标签。
标签值转义反斜杠、双引号及换行，HELP转义反斜杠及换行；SQL、参数、DSN和错误不进入文本。
MapperPrometheusContentType为text/plain; version=0.0.4; charset=utf-8。

例如，宿主先取得完整正文，再交给自己管理的HTTP响应或其它传输层：

```go
body, err := metrics.Prometheus(ctx, namapper_core.DefaultMapperPrometheusLimits())
if err != nil {
    return err
}
// body由宿主交付；HTTP访问控制、请求期限与写入失败处理也由宿主管理。
```

编码不查询数据库、不输出日志、不创建后台任务、不监听端口或安装路由；一次请求取消不改变观察域、
数据库执行和来源的关闭权限。读取与编码仍遵循上述跨方法和观察域非整体原子的边界。
## 显式中立指标桥

MapperMetricsSource.Neutral(config)把原观察源显式接入[nametrics-core](../nametrics-core/README.md)。
MapperCallMetricsSource.Neutral(config)只绑定原逻辑调用三族，沿用相同固定标签域、精度与完整预算；
没有方法时交付空目录，不额外注册数据库、行数、慢执行、缓存或流族。
MapperStreamMetricsSource.Neutral(config)只绑定原stream方法的八族合同，没有stream方法时交付空目录。
DefaultMapperMetricsBridgeConfig分别使用中立目录预算和每族固定域预算，默认目录最多100000条序列、
每族最多100000个标签组合与1MiB标签值。原Mapper源最多允许1000000序列，
较小的中立预算不足时整体返回容量错误，不遗漏方法或状态；可在中立硬上限内显式调整各项配置。

构造只读取原静态方法和固定状态矩阵，枚举每个族全部许可标签组合，
不会把当前采集值作为新身份学习。每个实际参与的族都有固定Domain；
没有stream方法时不注册流专属族，空方法目录得到空中立目录。
Catalog返回原中立目录的独立公开句柄，外部改动句柄或描述值不改变桥的绑定。

每个桥恰好绑定完整执行、独立缓存、纯逻辑或独立流四种原域中的一种，拒绝无源或混合身份。
MapperMetricsBridge.Snapshot(ctx, limits)读取该原源已经提供的观察事实，
再通过原中立目录的固定域和累计标签字节审计，失败或取消不交付半份样本。
Counter保持完整uint64，直方图保留原秒单位、非累计桶与饱和事实。
中立Gauge使用float64；桥只转换不大于2^53的原整数，在此范围内保持精确，
更大时返回ErrMapperMetricPrecision，整个快照拒绝。
直接使用原Mapper结构化快照或文本时，Gauge仍按原uint64合同交付。

```go
bridge, err := metrics.Neutral(namapper_core.DefaultMapperMetricsBridgeConfig())
if err != nil {
    return err
}
snapshot, err := bridge.Snapshot(ctx, nametrics_core.DefaultSnapshotLimits())
if err != nil {
    return err
}
body, err := snapshot.Prometheus(ctx, nametrics_core.DefaultPrometheusLimits())
```

桥和快照只提供观察能力，不取得SQL连接、事务或关闭权限；原公开源句柄重新赋值不重绑已创建的桥。
创建桥不登记全局Hub、不安装HTTP路由、不启动周期采集或OTLP导出，传输和生命周期仍由宿主管理。
跨方法和观察域的非整体原子边界保持原样。

本包当前不提供动态模板解析、typed Mapper自动缓存装配或OTLP出口。
固定 MySQL 来源的强类型结果集、同步逐行查询与 DML 命令可使用 [namapper](../namapper/README.md)。
固定 PostgreSQL 来源的强类型集合、单行、标量、同步逐行查询、auto/mandatory/never 连接选择及 mandatory DML 命令可使用 [namapper-pgsql](../namapper-pgsql/README.md)。
