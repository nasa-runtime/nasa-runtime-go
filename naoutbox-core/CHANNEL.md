# 冻结通道路由

ChannelRoutes为持久写侧准备有界、不可变的aggregate_type到lane映射。按精确原字节选择通道，未列出的聚合类型归入global；同一聚合类型的全部聚合实例选择同一lane，不从aggregate_id、租户或事件正文推导分片。

## 声明与边界

```go
routes, err := naoutbox_core.NewChannelRoutes(ctx, map[string]string{
    "Order": "orders",
    "Payment": "payments",
})
if err != nil {
    return err
}
channel, err := routes.Resolve("Order")
```

最多MaxChannelRoutes即1024条，键为1至128字节合法UTF-8且无NUL；lane为1至64字节，只允许小写ASCII字母、数字和`_-.`。ValidChannelName可单独检查lane。global为普通合法名称，`*`不表示持久lane。名称不trim、不改变大小写、不归一化Unicode，大小写、尾空格及组合形式不同的聚合类型保持独立。声明中的聚合类型遵守Go事件文本边界，NUL和非法UTF-8不能用于配置。

构造器先检查完整声明，再复制所有键和值，调用完成前输入map不得并发修改。交付后修改原map不会影响路由，值副本共享原不可变内容，没有更新或清空入口。空map和nil map均为有效空声明，全部合法聚合类型回退global；nil或零值ChannelRoutes无效，Resolve明确拒绝，不能以默认lane掩盖未准备策略。

Equal逐项比较完整有效声明，输入迭代顺序无影响；即使把某个类型显式映射到global与省略该类型的解析结果相同，两份声明仍不相等。无效对象始终不等。适配器可用此比较同值配置重放和异值变更，不能只比较当前一个事件的解析结果。

Snapshot只提供有效性、条目数和RetainedBytes。逻辑字节最多192KiB，只计冻结键和值，不等于map、字符串头和其它Go堆开销的总和；快照和普通格式化不输出路由材料。Resolve、Equal和Snapshot都是只读有界操作，不执行I/O或建立后台工作。

## 生效与持久顺序

该对象只是一份冻结候选，不安装进程全局策略，也不授予SQL、claim、路由变更或重分片资格。新建不同候选不会修改已有对象。长期组件应冻结借入候选的句柄值，并在同一执行域首次安装时比较完整声明，拒绝运行期换路由；所有共享持久表的参与者必须采用一致策略。已有事件的lane由原持久行决定，不能用新候选重新计算后移动旧事件。

MySQL与PostgreSQL写侧均可在首次组件准备前显式安装冻结路由，分别见[MySQL通道](../naoutbox-mysql/CHANNEL.md)和[PostgreSQL通道](../naoutbox-pgsql/CHANNEL.md)。MySQLLaneDispatcher使用独立lane锁，PostgreSQLLaneDispatcher使用独立lane租约及fencing token，均保序发布并确认精确前缀。两个后端的未分片入口均在非global声明下拒绝准备。仅创建ChannelRoutes不会让任何适配器开始写lane或分片投递。完整持久lane还需要共享参与者的一致配置、独立claim和精确确认条件；global与lane投递者的权威不能混用，不能以本地解析成功推断已经取得任何投递资格。

## 准备失败与观察

原context覆盖校验、复制和最终观察，交付前取消返回原错误及nil候选，不续期。观察panic或Goexit不交付候选，没有后台执行者或外部资源需要代替退出；调用者仍须等待自身构造调用和日志实际结束。

准备完成INFO；非法或超限声明有限ERROR，原预算结束有限WARN，后续有效准备INFO恢复，固定两类门禁记录抑制数，不按聚合类型或lane创建状态。观察借用nalog.For("naoutbox-core")，不输出映射、SQL、原错误或任意原材料。候选准备完成不代表它已经安装到持久写侧。
