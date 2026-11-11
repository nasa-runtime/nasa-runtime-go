# namapper-core

分页绑定值、同步批次划分与结构化 SQL 节点。分页保留正 limit、非负 offset 及 int64 范围；批次
借用原切片，不改变事务边界；PostgreSQL 渲染只按绑定节点分配序号，文本中的问号操作符不改写。

导入 `nasa/namapper-core`，Go 包名 `namapper_core`。本包没有数据库 I/O、连接池、后台任务或全局状态。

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

本包当前不提供动态模板解析、排序标识符目录、typed Mapper、缓存或数据库观测。
