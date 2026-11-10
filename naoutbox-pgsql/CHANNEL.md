# PostgreSQL 冻结通道路由

写侧按精确aggregate_type选择持久channel，未列出的类型归入global。同一类型的全部聚合实例共享lane，不从aggregate_id、tenant或正文计算通道。先统一全部共享参与者的声明，再开放业务入口；路由不是在线重分片接口。

## 安装与冻结

```go
err := naoutbox_pgsql.InstallChannelRoutes(ctx, map[string]string{
    "Order": "orders",
    "Payment": "payments",
})
if err != nil {
    return err
}
outbox, err := naoutbox_pgsql.NewPostgreSQLOutbox(ctx, config)
```

每个后端进程只有一份有界策略，全部Source共享，不按来源名称动态登记；MySQL与PostgreSQL分别安装，互不修改。安装必须早于任何store或dispatcher准备。首次组件准备尝试会在未安装时冻结空声明，即使后续schema检查失败也不能再切换为非global。纯ChannelOf读取在尚未安装时返回global，不会冻结声明。

声明遵守[核心路由边界](../naoutbox-core/CHANNEL.md)：最多1024条，类型为1至128字节合法UTF-8且无NUL；lane为1至64字节的小写ASCII字母、数字及`_-.`。不trim、不改变大小写、不归一化Unicode。完整校验并复制后发布，调用期间不能并发修改原map。相同完整声明可重放，不同声明返回ErrRoutesFrozen；显式类型到global与省略该类型仍是不同声明。没有清空或热更新入口。

安装及组件准备要求独立context，不能携带活跃或已结束的natx事务、独占会话标记。ErrRoutesScope等同natx.ErrActiveSQLScope；活跃作用域中的拒绝会保留原失败资格，取消派生context不能绕过该约束。原context覆盖完整准备，不为步骤续期。

唯一准备位包含最终日志，竞争调用立即ErrRoutesBusy，不排队。完整策略在最终安装INFO前原子发布；发布前取消不安装，发布后的日志异常或取消不能撤回已生效声明。ChannelRoutingState只提供Installed、Routes、LaneMode和Preparing，不暴露材料，也不授予SQL或投递权威；准备日志阻塞时纯读取仍可用。

## 启动与持久事实

构造器沿原SQL来源只读核对public固定永久表，不执行DDL、移动事件或重算历史通道。global模式拒绝任何非global行。lane模式读取至多1025对C字节精确的非global类型与通道，超出1024对即拒绝；每对必须合法且与冻结声明一致。随后对每个配置的非global类型至多执行一次精确EXISTS检查，拒绝其历史global或其它lane记录，包括已经投递和死信记录。未映射的global类型不受不同类型数量限制。

返回行数和查询次数有界不代表数据库扫描工作有固定上限。宿主须维护索引、表规模和启动期限，全部查询使用原context预算。Rows真实关闭、事务结束和最终日志退出前保留原来源责任，取消或Close观察超时不能把仍在执行的数据库操作当作已结束。

历史冲突返回ErrMode，不自动迁移。改变声明需要独立的业务迁移方案与全部共享参与者协调，不能通过删除待投记录或重新解释终态行绕过。构造检查无法检测其它进程尚未写入的错误配置；全部语言、进程与Source仍须采用相同声明和协议。

INSERT显式绑定原策略解析的channel。目标event_id重复时，在同一事务FOR UPDATE核对完整不可变内容及该channel；其它合法通道返回ErrConflict，非法持久名称返回ErrCorrupt。同内容同通道重放可成功，包括已经派发的事件，不产生新的本地提交提示。不能用重复核验成功推断原业务SQL可以再次执行，也不能按当前声明搬移旧行。

空配额声明拒绝任何public.outbox_tenant_quota账本行，包括零计数。显式安装并初始化可启用[租户在飞配额](QUOTA.md)，覆盖global及独立lane；受信归因和路由本身不授予记账资格。

## 消费与提示

PostgreSQLDispatcher使用dispatch-global角色，安装包含非global目标的声明后拒绝准备。PostgreSQLLaneDispatcher要求已安装至少一个非global目标，固定单个精确channel，使用dispatch-lane角色及原lane的租约、fencing token和精确确认条件，与兼容的dispatch_batch_channel共同竞争。lane模式的global回退行也必须使用PostgreSQLLaneDispatcher，不能用dispatch-global角色消费。完整接入见[独立lane租约投递](DISPATCH.md#独立lane租约投递)。

可选CommitWakeup仍是原Source的global本地提示，同一store在同一物理事务只登记一次。Config.ChannelWakeups可另显式配置最多1024个精确lane实例，每个实际新增事件的已配置lane在同事务合并一次；精确重复不新增提示，也不占新的通知额度。ChannelWakeups中的global只观察持久global回退行，它与所有lane共享的CommitWakeup含义不同。全部动作共用natx的64通知预算，登记超限使原事务只能回滚。详见[精确lane提示](README.md#精确lane提示)。只有明确提交后才通知，没有跨进程广播，消费者仍须周期查询持久事实并按原event_id幂等。

安装使用固定有界诊断门禁及nalog.For("naoutbox-pgsql")，只观察条目数、模式和固定失败类别，不输出映射、SQL、事件或原错误。日志不持控制锁，原准备位覆盖真实观察退出。
