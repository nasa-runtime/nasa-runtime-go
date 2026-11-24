# nafka

`nafka` 向显式配置的 Kafka 来源发布原始记录，以 broker 确认的主题、分区和 offset 作为投递凭据。生产方占用有界队列，等待超时后仍可用同一收据查询最终结果。

## 创建生产来源

```go
producer, err := nafka.NewProducer(nafka.ProducerConfig{
    Name:    "billing",
    Brokers: []string{"kafka.example:9092"},
    Topics:  []string{"billing.events"},
})
```

`Brokers` 指定 Kafka TCP bootstrap 地址。客户端按该集群返回的 broker 拓扑投递。`Topics` 是本来源允许写入的已有 Kafka 主题。主题须在 Kafka 中创建，并由部署方控制 broker 和主题权限。`Name` 用于区分状态和 Kafka 客户端身份，省略时使用 `default`。

每个来源默认允许 10,000 条待确认记录及 64 MiB 记录数据。单条数据默认上限为 995,000 字节，可用 `MaxRecordBytes` 调整。字节额度包含 key、value、Kafka 头名和头值。按 broker 配置调整消息上限。`RequestTimeout` 默认 30 秒，`DeliveryTimeout` 默认 120 秒。

## 原始记录与真实回执

`Submit(ctx, record)` 在调用时复制已准入数据。Kafka 的 null 和显式空字节保持区别，重复的业务头按输入顺序发送。默认事件是 `DEFAULT`，由 `X-Nasa-Event` 传递。业务头不得使用框架保留字段。显式 `Partition` 固定目的分区。普通非 null key 按 Kafka murmur2 路由，无 key 时由客户端为批次选择分区。

`Receipt.Wait(ctx)` 在 Kafka 幂等生产成功并取得全部同步副本的确认后返回实际坐标。等待的上下文取消后可继续用同一收据等待。若客户端终止投递且没有可验证的回执，收据返回 `ErrDeliveryUnknown`，记录仍有可能已存入 Kafka。来源满额会拒绝准入，`Snapshot` 可以观察当前待确认的记录数、字节数及终态计数。

`Close(ctx)` 关闭新记录准入并等待已接管记录的实际回调和客户端连接关闭。等待提前结束时可再次调用，直到同一次关闭完成。各条记录的投递结果由各自的收据提供。
