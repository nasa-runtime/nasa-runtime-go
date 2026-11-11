# nametrics-core

中立的静态指标目录。启动时整批审计指标定义和完整标签域的最坏序列预算，取得冻结的族资格，
让不同业务组件在合并指标前共享名称、类型、标签顺序、单位和直方图语义。
本包不拥有数据库、采集器、后台任务或网络监听器。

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

本包当前只提供不可变定义与预算合同，不提供样本写入、指标源所有权、全局Hub、运行时拒绝诊断、
Prometheus或OTLP统一出口。静态预算不预留任何后台诊断序列。Mapper自己的观察源及有界文本见
[namapper-core](../namapper-core/README.md#有界结构化指标源)；它们当前没有自动注册到这个目录。
