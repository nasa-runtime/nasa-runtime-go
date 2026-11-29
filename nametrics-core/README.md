# nametrics-core

中立的静态指标目录。启动时整批审计指标定义和完整标签域的最坏序列预算，取得冻结的族资格，
让不同业务组件在合并指标前共享名称、类型、标签顺序、单位和直方图语义。
实际样本可以按原目录做整批校验并冻结为独立快照，也可以用预分配记录器累计原生指标；
多个原目录可以显式分组并合并各自快照，固定部署身份可以通过受检Reader投影统一附加。
目录和普通读者按同步调用工作。资源采样器由宿主显式启动，拥有自己的周期采集任务。
需要应用资源生命周期约束时，可由 [napp.MetricsBinding](../napp/README.md) 保留原资源借用和退役门禁。
应用配置中的部署身份可用 napp.ParseMetricsIdentity 或 ConfigSnapshot.MetricsIdentity 投影，再交给固定身份出口。

## 当前进程和文件系统采样

`NewResourceCollector` 冻结启用设置、采样预算和白名单，交付实现 `Reader` 的资源来源。默认停用。`Start` 启动单个受管周期任务，首轮立即采样。Linux 和 macOS 读取当前进程的累计 CPU、缺页、上下文切换、内存、线程与描述符，Linux 另提供进程 I/O。macOS 的内存与线程统计使用原生接口，构建时需要 cgo。

文件系统按固定别名采样字节、inode 和只读状态，重复挂载只由首个匹配别名报告。Linux 的 `NetworkInterfaces` 白名单按固定别名报告当前网络命名空间接口的收发字节、报文、错误及丢弃累计量。快照只读取缓存。每个来源分别报告 `napp_resource_collection_state`、可用性、最近成功时间、失败累计和采样耗时。过期或失败会撤销原资源值的显示资格。

Linux 的 `Cgroup` 从当前进程成员关系与挂载信息确定唯一可见的 cgroup v2。它分别报告 CPU、内存、进程线程数、压力及白名单设备的 I/O。CPU 和内存限额描述当前层级，祖先限制可能更严格。无限控制器限额省略；缺席、权限失败和目录不明确通过来源状态报告。

`StopAdmission` 撤销新采样和缓存发布资格，`Wait` 等待已经进入的系统调用真实退出。超时的采样轮次仍持有唯一采样名额，宿主在排干确认后可以释放依赖。

## 冻结目录

NewCatalog(families, limits)接收FamilyConfig列表。每项包含Descriptor和正数MaxLabelSets，
后者声明该族完整标签组合的上限，不能根据请求、用户或任意key无限扩张。
这是启动期合同审计；调用者必须正确计算标签域，可通过Domain显式冻结许可组合，
当前没有动态写入或运行时标签计数器。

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

同名重复项仅在类型、说明、单位、有序标签、边界、MaxLabelSets及原Domain身份全部相同时幂等。
不同语义返回ErrConflict。另检查直方图展开的_bucket、_sum、_count名称，
避免标量与直方图使用同一个公开文本名称；nametrics_samples_rejected_total保留给进程诊断。
无效定义返回ErrInvalid，所有构造错误均返回nil目录。

## 使用

```go
domain, err := nametrics_core.NewLabelDomain(nametrics_core.LabelDomainConfig{
    LabelNames: []string{"outcome"},
    Values: [][]string{
        {"ok"},
        {"error"},
        {"cancelled"},
    },
    Limits: nametrics_core.DefaultLabelDomainLimits(),
})
if err != nil {
    return err
}
catalog, err := nametrics_core.NewCatalog([]nametrics_core.FamilyConfig{
    {
        Descriptor: nametrics_core.Descriptor{
            Name: "orders_requests_total",
            Help: "固定订单入口完成量。",
            Kind: nametrics_core.Counter,
            LabelNames: []string{"outcome"},
        },
        MaxLabelSets: 3,
        Domain: domain,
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

## 显式固定标签域

NewLabelDomain接收LabelDomainConfig，其中LabelNames固定标签名称及顺序，Values逐项枚举许可值组合，
Limits提供MaxCombinations和MaxLabelBytes。必须至少有一个组合，每个组合的值数量与标签名数量相同；
无标签的族使用一个空组合。名称规则与Descriptor一致，每个值必须为合法UTF-8且最多4096字节。
重复组合返回ErrConflict，不能作为额外容量重复计数。

DefaultLabelDomainLimits允许最多100000个组合、1MiB累计标签值；显式上限分别为100000和16MiB且必须为正数。
字节预算对每个组合内的重复值分别计费，组合数或累计字节超限返回ErrCapacity，
形状或配置错误返回ErrInvalid，均不交付部分域。所有名称与组合键在构造时独立持有，
不从后续采集学习新标签。Combinations交付精确组合数，LabelBytes交付构造时计费字节，
Contains只查询成员资格，不修改原域；不符合标签形状时返回ErrSampleInvalid。

将固定域赋给FamilyConfig.Domain时，名称及顺序必须与Descriptor.LabelNames完全相同，
MaxLabelSets必须等于域中精确组合数。零值Domain句柄无效，不能降为未绑定策略。
目录保留原域身份；公开Domain句柄置零或重新赋值不会重绑已取得的目录和族。
Family.LabelDomain交付同一原域的独立句柄；未绑定时返回nil且无错误。
重复族声明要求同一原域身份，独立构造但值相同的域不作为幂等别名。

FreezeSnapshot在每次采集都检查原固定域成员资格，域外值返回ErrSampleInvalid，
即使单批样本数低于MaxLabelSets也不能逐次替换成请求、用户或任意key。
运行期才登记的稳定业务维度可用 `FamilyConfig.ReservedLabelBytes` 与 `MaxLabelSets` 预留生命周期容量。每次完整快照通过后原子接纳新组合。暂时缺席的组合继续占用预算，超额时拒绝整次登记。该方式独占族名，可由采集器和固定部署身份投影使用。`Domain` 和 `ReservedLabelBytes` 均未声明时，目录只审计单批容量。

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

未绑定Domain时，单批组合上限不能证明跨采集周期的标签值域已经固定；采集方仍须从启动期封闭身份生成标签，
不能把用户、请求、任意key或错误正文不断替换进同一个样本位置。快照校验也不证明业务动作已发生，
样本的采集时序和外部事实仍由原组件负责。

`Snapshot.Families(ctx)` 将当前样本与同一快照固定的 `Descriptor` 配对，交付按名称排序的完整指标族。返回值独立，族内保留原样本和标签顺序，只有实际出现样本的定义参与输出。结构化出口可据此保留目录说明、单位和显式分桶。 [OTLP/HTTP 导出](../natelemetry/README.md#otlphttp-collector)

## 有界Prometheus文本

Snapshot.Prometheus(ctx, limits)只编码已经审计并冻结的原值，不重新调用采集方。
PrometheusLimits.MaxBytes是完整文本的字节上限，默认1MiB，允许1字节至16MiB，
与标签累计字节和静态序列预算分别生效。超限返回ErrPrometheusCapacity及nil，
取消返回context错误及nil，均不交付部分族、桶或正文。底层文本缓冲区容量也不超过MaxBytes，
返回字节独立持有。

按目录名称顺序为每个族输出一次HELP和TYPE；同族样本保持输入顺序，
没有样本的族仍输出声明，完全空的目录输出空正文。每批先按族分组一次，不逐族反复扫描全部样本。
Counter直接输出完整十进制uint64；Gauge和sum以浮点文本编码，NaN、+Inf和-Inf分别保留。
HistogramValue.Buckets在出口转换为饱和累计le桶，包含+Inf、sum和count，不改变原数组。
桶上界使用原Unit的数值，不隐式转换为秒。Saturated元数据不展开成新的文本标签或序列。

标签值转义反斜杠、双引号及换行，HELP转义反斜杠及换行。内容类型常量
PrometheusContentType为text/plain; version=0.0.4; charset=utf-8。

## Prometheus Remote Write 编码

`Snapshot.RemoteWrite(ctx, timestampMillis, limits)` 将同一批已冻结指标编码为 Protobuf 与 Snappy block，保留累计计数、仪表和经典直方图的全部桶、`sum` 与 `count`。每条序列带唯一的 `__name__`，标签按字典序排列，空值省略。调用方提供整批统一的 Unix 毫秒时刻。

默认 `RemoteWriteLimits` 允许 5000 条展开序列，原正文和压缩正文分别最多 1MiB。任何容量不足都拒绝整批。调用方按同一序列的取样顺序投递，并负责接收端、鉴权和传输生命周期。
调用者先取得完整正文，再交给自己管理的传输层；访问控制、请求与写入期限、网络错误处理均由宿主管理。
编码不执行I/O，不监听端口或安装HTTP路由，也不把取消当作原业务动作已经停止的证据。

## 原生固定域记录器

NewRecorder(catalog, limits)要求全部指标族都绑定固定Domain，按完整许可组合预分配所有单元，
零值单元也始终参与快照。构造时先审计全部标签值的累计字节，再分配单元；
limits使用SnapshotLimits，默认1MiB、允许1字节至16MiB，不足返回ErrCapacity，
未封闭的族或无效目录返回ErrInvalid。空目录合法。

Recorder.Catalog交付原目录的独立句柄。用原Family资格及固定Labels调用Bind取得Instrument，
名称和内容相同的新目录不能替代原资格。域外值或标签形状不符返回ErrSampleInvalid，
Bind不会新增单元。构造后不再注册标签、扩大容量或按请求建立状态表。
公开Recorder、Catalog或绑定时的Labels重新赋值不会重绑已有Instrument。

Instrument.Add(delta)只更新counter，完整uint64增量饱和累加，溢出后保留最大值并标记Saturated。
Set(value)只更新float64 gauge，覆盖当前值并保留负数、NaN及正负无限值。
Observe(value)只更新histogram，按原Unit把值计入首个满足value<=bound的有限桶，
否则进入无限桶；同步累计非累计桶、浮点sum和饱和count。NaN进入无限桶并使sum保留NaN。
零值Instrument返回ErrInvalid，使用不匹配的方法返回ErrSampleInvalid，拒绝不改变任何值。

例如，固定counter族可以在启动时绑定一次，再用于业务计数：

```go
recorder, err := nametrics_core.NewRecorder(catalog, nametrics_core.DefaultSnapshotLimits())
if err != nil {
    return err
}
family, err := catalog.Lookup("orders_requests_total")
if err != nil {
    return err
}
completed, err := recorder.Bind(family, []nametrics_core.Label{
    {
        Name: "outcome",
        Value: "ok",
    },
})
if err != nil {
    return err
}
err = completed.Add(1)
```

Recorder.Snapshot(ctx, limits)读取全部单元并通过原目录冻结为独立Snapshot，可直接参与Group.Merge或文本编码。
本次标签预算小于完整预分配域时返回ErrCapacity，取消不交付部分单元。
每个单元在同一锁内读写，直方图count与桶的饱和和保持一致；跨单元不承诺整体同一时刻。
锁内只处理本地数值和数组，不调用宿主代码或执行I/O。返回值独立，可并发记录和读取。
记录器不创建采集循环、监听端口或登记全局Hub。

## 多目录与快照合并

NewGroup(catalogs, limits)冻结原Catalog集合并审计完整公共命名空间。
DefaultGroupLimits最多登记64个目录，硬上限256；CatalogLimits和DomainLimits分别采用中立默认预算。
所有原目录的最坏序列数完整相加，当前没有样本或所有值为零也不能释放这份静态责任。
合并后的唯一族数量、全局序列数，以及每族固定域的组合数和累计值字节分别受限。
重复登记同一原目录返回ErrConflict，公开句柄的别名也不能重复计入来源。

同名族的类型、说明、单位、有序标签和分桶必须完全一致，且各自具有互不相交的固定Domain，
才能合并为一个族。域相交、同名语义不同或重复族缺少固定域均返回ErrConflict。
合并保留每条原标签组合的独立数值，不对两个来源的值求和、覆盖或自动加来源标签。
唯一族保留自己的原域策略，未绑定Domain的唯一族不会自动变为封闭域。
直方图_bucket、_sum、_count与其它族的跨目录名称冲突同样拒绝。
合并使用新固定域成员表，不扩大原来源的许可域。

Group.Catalog交付合并目录的独立公开句柄，CatalogCount包含必须参与的全部原目录，空目录也计数。
Group.Merge(ctx, snapshots, limits)要求每个登记的原目录恰好提供一份已冻结Snapshot；
输入顺序任意，输出按目录登记顺序及各自样本顺序稳定排列。
内容相同的新目录、重复快照、缺失来源或零值句柄均不能替代原来源资格。
完全空的目录集合合法，可合并为空快照。

SnapshotLimits在合并后的全部标签值上累计计费，不能按每个来源分别放宽。
输出再次通过合并目录的形状、域和预算审计；容量不足或取消不交付部分来源。
原公开组、目录或输入快照句柄重新赋值不改变已经开始的合并，输出标签与值数组独立。
这项操作只组合已冻结事实，不调用采集器、不创建任务，也不证明来源在同一时刻采集或业务动作已经发生。
例如，分别使用mysql和postgresql标签的相同指标合同可以合并；
同一PostgreSQL来源的两份驱动视图若具有相同标签域，则拒绝重复计数。

## 固定部署身份

NewIdentity(config, defaults)冻结同一进程跨出口使用的部署标签，不读取环境变量或推断主机身份。
所有值只接受ASCII字母、数字、点、下划线和连字符，必须非空：

| 配置字段 | 指标标签 | 字节上限与缺省 |
| --- | --- | --- |
| ServiceName | service_name | 63；为空时使用defaults.Application |
| Environment | deployment_environment | 32；必须显式提供 |
| Cluster | cluster | 63；必须显式提供 |
| InstanceID | service_instance_id | 128；仅Environment为local时允许使用defaults.LocalInstance |
| Region | region | 可选指针，提供时1至63 |
| Zone | zone | 可选指针，提供时1至63 |
| ServiceVersion | service_version | 可选业务制品版本，提供时1至64 |

IdentityDefaults中非空的TelemetryServiceName、TelemetryInstanceID必须与最终服务和实例一致，
冲突返回ErrConflict；非法标识返回ErrInvalid。可选字段的nil表示不附加该标签，非nil空值拒绝。
Labels返回独立且按名称排序的四至七项；构造参数或返回列表的后续改动不影响原身份。
默认格式化不展开部署或实例值。身份是宿主声明的固定业务归属，不是来源业务动作的执行证据。

NewIdentityReader(config)借用原Reader，把同一固定身份追加到它的全部指标，
并为目标Descriptor与Domain一并建立可复验的合同。DefaultIdentityReaderConfig采用默认目录与每族固定域预算。
读者须全部使用固定Domain，构造只读取元数据，不触发数据Snapshot或关闭来源。
构造在调用宿主元数据前保留原Identity身份，公开句柄后续重赋不改变部署归属。

来源已有某个将要附加的标签时整体返回ErrConflict，即使值相同也不覆盖；
未配置的可选身份标签不占用对应名称。变换后每族标签不得超过32个，
完整域的组合数、原字节及每组合新增身份字节都必须满足预算。
身份不增加时间序列条数，目录完整序列预算仍保留，任何超限均整体拒绝。

```go
identity, err := nametrics_core.NewIdentity(nametrics_core.IdentityConfig{
    ServiceName: "orders",
    Environment: "prod",
    Cluster: "cluster-a",
    InstanceID: instanceID,
}, nametrics_core.IdentityDefaults{})
if err != nil {
    return err
}
config := nametrics_core.DefaultIdentityReaderConfig()
config.Reader = reader
config.Identity = identity
identified, err := nametrics_core.NewIdentityReader(config)
```

IdentityReader实现Reader，可继续接入Collector或HTTP处理器。Snapshot只接受原来源目录的快照，
错误原样返回，按原样本标签顺序追加固定身份，再进行目标目录的整批审计。
Counter、Gauge、Histogram值及饱和事实保持原样，追加身份也计入本次累计标签字节预算；
取消、来源不符或超限不交付部分快照。原来源目录、域和样本不会被改写，
目标Catalog和返回样本均可独立读取，跨来源和方法的非整体原子边界保持原样。

## 显式有界同步采集

Reader通过Catalog提供稳定原目录，通过Snapshot同步交付该原目录的完整冻结快照。
Recorder、MapperMetricsBridge和Collector均可作为Reader使用。
Catalog只提供元数据，实际读取及其I/O预算由Snapshot实现承担；读者必须保留内部真实读取和defer责任。

NewCollector(config)冻结读者列表并逐个读取元数据，立即复制返回的原目录身份，再通过Group完整审计。
所有读者的族必须绑定固定Domain，避免跨次采集逐步替换任意标签值；
空读者集合合法。构造不调用数据Snapshot，不关闭任何读者，也不创建后台循环。
DefaultCollectorConfig使用默认GroupLimits和MaxConcurrent=1，
显式并发范围为1至64；增加并发前，宿主须确认所有借用读者支持该并发度。

Collector.Snapshot(ctx, limits)先取得非等待并发槽，再检查ctx并按登记顺序调用全部读者，
核实每个返回值恰好属于该读者原目录，最后交付受检合并快照。
同名新目录或其它读者的快照不能替代；返回后立即捕获内部只读状态，后续读者重赋此前的公开句柄不改变已收到的事实。
limits为全体来源的累计标签预算，同时传给各读者，不能按来源分别放宽。
忙时立即返回ErrCollectorBusy，不建立等待队列或额外后台请求。

槽位覆盖ctx检查、读者真实正文、defer和合并审计。取消只表达预算；
已进入的读者没有实际返回时，调用仍进行中，槽位继续占用。
读者错误原样返回，库不调用其Error、Is、As或Unwrap；panic和Goexit保留原栈，真实退出后释放槽。
所有失败都不交付部分来源，借用读者的停止、关闭和来源生命周期由宿主管理。
调用者仍负责其内部I/O期限，取消不能强制中断不遵守预算的读者。

Collector.Catalog返回原合并目录的独立句柄，可作为更高层固定采集器的元数据；
Stats交付Readers、MaxConcurrent和实际InFlight。InFlight不包括已经交付快照后的文本编码或传输。
采集器不提供HTTP路由、定时轮询、自动重试或读者关闭能力；宿主自行接线传输和生命周期。

本包当前提供不可变定义、预算合同、固定域原生记录器、整批样本校验、目录组、快照合并、有界文本及显式同步采集，
不提供外部指标源生命周期管理、全局Hub、运行时拒绝诊断、自动轮询或OTLP服务。
HTTP适配由宿主显式挂载[nametrics-http](../nametrics-http/README.md)，本包不监听端口或安装路由。
静态预算不预留任何后台诊断序列。Mapper自己的观察源及有界文本见
[namapper-core](../namapper-core/README.md#有界结构化指标源)；可使用其
[显式中立指标桥](../namapper-core/README.md#显式中立指标桥)生成固定目录及受检快照，没有全局自动注册。
