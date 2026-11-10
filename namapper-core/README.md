# namapper-core

后端中立的分页绑定值和同步批次划分。分页在构造、解码和交付绑定值时保留正 limit、非负 offset
及 int64 范围；批次借用原切片，不隐式改变数据库事务或重试边界。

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

本包当前不提供 SQL 模板渲染、排序标识符目录、typed Mapper、缓存或数据库观测。
