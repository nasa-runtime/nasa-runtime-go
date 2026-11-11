# nametrics-core

中立的静态指标目录。启动时整批审计指标定义和完整标签域的最坏序列预算，取得冻结的族资格，
让不同业务组件在合并指标前共享名称、类型、标签顺序、单位和直方图语义。
实际样本可以按原目录做整批校验并冻结为独立快照。本包不拥有数据库、采集器、后台任务或网络监听器。

## 冻结目录

NewCatalog(families, limits)接收FamilyConfig列表。每项包含Descriptor和正数MaxLabelSets，
后者声明该族完整标签组合的上限，不能根据请求、用户或任意key无限扩张。
这是启动期合同审计；调用者必须正确计算标签域，当前没有动态写入或运行时标签计数器。

Descriptor包含Name、Help、Unit、Kind、LabelNames、HistogramBounds。Kind为Counter、Gauge或Histogram；
非直方图禁止分桶，直方图须有非空、有限且严格递增的边界。边界单位由Unit明确，不默认当作秒；
允许负数边界。标签名唯一且有序，le由直方图文本协议保留，业务不能声明。
Name使用ASCII字母、数字、下划线和冒号，首字符不能是数字；标签名不允许冒号。
Help为非空单行UTF-8，Help和Unit均拒绝NUL、回车与换行。

每个指标名最多128字节，Help最多1024字节、Unit最多32字节；标签名最多32个且每个不超过64字节，
直方图最多64个有限边界。DefaultLimits允许最多4096个输入声明、100000条展开时间序列；
显式Limits必须为正数且不超过这两个上限。重复输入也占输入声明数量预算。

每个counter/gauge标签组合占一条序列；直方图按有限边界数加三计算，包含+Inf、sum和count。
先检查完整剩余预算再做乘法，巨大MaxLabelSets不能通过整数溢出获得资格。整批不足返回ErrCapacity，
不截断族、标签域或直方图。空目录合法，总预算为0。

同名重复项仅在类型、说明、单位、有序标签、边界及MaxLabelSets全部相同时幂等。
不同语义返回ErrConflict。另检查直方图展开的_bucket、_sum、_count名称，
避免标量与直方图使用同一个公开文本名称；nametrics_samples_rejected_total保留给进程诊断。
无效定义返回ErrInvalid，所有构造错误均返回nil目录。

## 使用

```go
catalog, err := nametrics_core.NewCatalog([]nametrics_core.FamilyConfig{
    {
        Descriptor: nametrics_core.Descriptor{
            Name: "orders_requests_total",
            Help: "固定订单入口完成量。",
            Kind: nametrics_core.Counter,
            LabelNames: []string{"outcome"},
        },
        MaxLabelSets: 3,
    },
}, nametrics_core.DefaultLimits())
if err != nil {
    return err
}
family, err := catalog.Lookup("orders_requests_total")
if err != nil {
    return err
}
descriptor, err := family.Descriptor()
```

Descriptors按指标名称排序，Lookup精确匹配、不裁剪或折叠大小写，未知名称返回ErrNotFound。
Catalog.WorstCaseSeries交付完整目录上界；Family.MaxLabelSets和Family.WorstCaseSeries交付该族已审计上界。
Family保留原目录身份，公开Catalog句柄重新赋值不改变已有Family的定义。
构造时复制字符串、标签与分桶，返回值也独立；固定目录可并发读取，调用者自行同步公共变量的重新赋值。
零值Catalog或Family不授予资格，读取返回ErrInvalid。

## 受检样本快照

Catalog.FreezeSnapshot(ctx, samples, limits)把本次采集值按原冻结目录整批校验。
Sample.Name和Kind必须匹配原定义，Labels名称与顺序必须完全相同；未使用的值字段保持零值：
Counter使用uint64 Counter字段，Gauge使用float64 Gauge字段，Histogram使用非nil Histogram字段。
Counter保留完整uint64；Gauge及HistogramValue.Sum保留IEEE浮点值，包括NaN和无限值。
直方图Bounds必须与原定义完全一致，Buckets为非累计桶、比有限边界多一项，Count须等于所有桶的饱和和。
Saturated保留采集方声明，不因编码改写原计数事实。

相同族和标签值组合不能重复，每族实际组合数不能超过原MaxLabelSets，
其它族未使用的预算不能借给超限族。允许省略尚无样本的族，实际Series包含所有桶、sum和count。
单个标签值必须为合法UTF-8且不超过4096字节；SnapshotLimits.MaxLabelBytes限制整批标签值累计字节，
默认1MiB、显式范围1至16MiB。每个样本中的重复字符串也分别计费，UTF-8按字节计算，
这项预算不等于整个进程的内存上限。样本条数同时受原目录完整序列上界约束。

形状不符或重复组合返回ErrSampleInvalid，组合或累计字节超限返回ErrCapacity，
取消返回context错误，均不交付部分快照。构造和读取不调用采集器、不执行I/O或创建后台任务。
Snapshot.Samples按输入顺序返回独立标签和值数组；输入及返回值后续改动都不影响原快照。
Snapshot.Series和LabelBytes分别交付本次实际序列与标签字节占用；原Catalog句柄重新赋值不重绑快照。
零值Snapshot不授予读取资格，返回ErrInvalid。

单批组合上限不能证明跨采集周期的标签值域已经固定；采集方仍须从启动期封闭身份生成标签，
不能把用户、请求、任意key或错误正文不断替换进同一个样本位置。快照校验也不证明业务动作已发生，
样本的采集时序和外部事实仍由原组件负责。

本包当前提供不可变定义、预算合同和整批样本校验，不提供可变累加写入、指标源所有权、全局Hub、运行时拒绝诊断、
Prometheus或OTLP统一出口。静态预算不预留任何后台诊断序列。Mapper自己的观察源及有界文本见
[namapper-core](../namapper-core/README.md#有界结构化指标源)；它们当前没有自动注册到这个目录。
