# naidempotency

按请求命名空间、SHA-256指纹和随机执行租约区分首次执行、完成重放、并发在途与指纹冲突。`IdempotencyStore`把业务裁决和存储失败分开；任何错误及零值裁决都不能放行业务副作用。

`InMemoryIdempotencyStore` 只保留当前进程记录，重启后记录失效。[MySQL 持久适配](MYSQL.md)和 [PostgreSQL 持久适配](PGSQL.md)通过固定 natx 来源把幂等记录、业务写入与完成结果放入同一事务，也支持事务外持久响应重放。[Redis 适配](REDIS.md)提供带 TTL 的跨副本响应重放。[HTTP 幂等层](../naweb/README.md#http-幂等)在身份和路由通过校验后使用明确注入的存储。

## 使用

```go
store, err := naidempotency.NewInMemoryIdempotencyStore(naidempotency.MemoryConfig{
    MaxRecords: 1024,
    MaxBytes: 16 << 20,
    MaxOperations: 64,
    MaxResponseBytes: 64 << 10,
    AllowedHeaders: []string{"content-type", "x-result"},
})
if err != nil {
    return err
}
lease, err := naidempotency.NewExecutionLease()
if err != nil {
    return err
}
key := naidempotency.IdempotencyKey{
    Tenant: tenant,
    Subject: subject,
    RouteID: "orders.create",
    ClientKey: clientKey,
}
fingerprint := naidempotency.Fingerprint(equivalentRequest)
outcome, err := store.Begin(ctx, key, fingerprint, lease)
if err != nil {
    return err
}
switch outcome.Kind {
case naidempotency.FirstExecution:
    // 业务层确认副作用结果后，用同一key、指纹和lease调用Complete。
case naidempotency.Replay:
    // 直接交付outcome.Response，不再次执行业务。
case naidempotency.ConcurrentInFlight:
    // 返回明确在途冲突，不等待或偷取原执行权。
case naidempotency.FingerprintConflict:
    // 同一个client key对应不同请求，拒绝执行。
default:
    return naidempotency.ErrInvalid
}
```

四段身份原样比较，不trim、不改变大小写、不做Unicode归一化，也不通过分隔符拼接。每段最多1024字节。存储接受空字段和原始Go字符串；宿主必须独立验证tenant、subject、稳定route及client key的真实性和权限，不能把空字段当作已隔离的Web命名空间。跨语言身份须使用双方认可的相同UTF-8字节。

Fingerprint只计算传入字节的SHA-256。请求体、查询、业务header及内容等价规则由宿主确定，并在调用前限制输入大小；它不会自动解析JSON或替调用者规范化请求。每次占位尝试须独立生成lease，禁止重用；即使请求指纹相同，旧lease也不能完成或中止新lease的记录。租约是执行令牌，没有时间续租或自动过期语义。

## 状态与失败

| 操作 | 当前记录 | 裁决或状态变化 |
| --- | --- | --- |
| Begin | 不存在且容量足够 | 原子占位，FirstExecution |
| Begin | 同指纹、仍在途 | ConcurrentInFlight，不授予新执行权 |
| Begin | 同指纹、已完成 | Replay，交付独立响应副本 |
| Begin | 不同指纹 | FingerprintConflict，不改变原记录 |
| Complete | 在途且指纹、lease同时匹配 | 验证策略及容量后保存响应，返回true |
| Abort | 在途且指纹、lease同时匹配 | 删除占位并返还容量，返回true |
| Complete/Abort | 不存在、已完成或所有权不匹配 | 返回false，保留当前记录 |

存储期限只约束本次尚未线性化的操作。调用前及进入状态锁后检查context；状态已经发布后，日志期间取消不会改报成未执行。业务仍须遵守原请求期限。取消、超时、异常退出和调用者离开都不会自动Abort、过期占位或重跑业务。

Complete的响应不合规或容量不足时保留原在途记录。业务若已经产生副作用，不能把这个错误解释为业务未执行，不能自动Abort后重试。只有确认原业务及其派生工作已退出、且不会迟到产生副作用时，才可以Abort并允许新执行。已完成记录不能被Abort删除；存储也不因容量压力淘汰它们。

状态转换先于锁外日志，实际日志返回前继续占用操作槽位。日志panic或Goexit可能让调用者拿不到已经发布的裁决，但不会回滚占位、完成或删除；宿主须按未确认结果处理，不能据此重复业务。日志与Snapshot不输出身份、指纹、令牌、响应或原始错误。日志管理器由宿主管理，组件仅借用`nalog.For("naidempotency")`。

## 容量和响应策略

| 配置 | 范围与计费 |
| --- | --- |
| MaxRecords | 1至16384，共享在途及完成记录 |
| MaxBytes | 1至256MiB，每条固定计费128字节，加四段身份、已完成正文和header名称/值字节 |
| MaxOperations | 1至1024，覆盖操作、响应副本与最终日志；满时立即ErrCapacity |
| MaxResponseBytes | 0至1MiB，0只允许空正文 |
| AllowedHeaders | 最多32项不同的小写HTTP token，空白名单只允许无header响应 |

MaxBytes是逻辑保留预算，含固定记录计费，不能当作Go堆或整个进程内存的精确测量；map、slice、同步结构及正在交付的副本仍有有限额外开销。调用者已经持有的输入和返回副本也不计入保留量。Begin只预留在途记录，不预留最大完成响应；宿主应为预计响应留足共享空间，Complete仍可能明确拒绝。

响应状态只允许200至599，最多32个header，名称和值合计最多16KiB；值只接受可见ASCII及水平制表符，不接受换行或其它控制字符。header必须在固定白名单中，重复header及原顺序保留。连接控制、cookie、认证凭据和content-length不能加入白名单；其它header是否含敏感业务信息仍由宿主审定。正文允许任意字节；输入和每次重放均隔离副本，调用者不得在调用尚未返回时并发修改输入。

没有TTL、后台淘汰或隐式清空。达到记录或字节上限后，新占位失败关闭，已有记录仍可查询或由合法在途所有者中止；完成记录保留到存储被宿主整体释放。重新创建存储会丢失旧证据，不能用于恢复尚未确认的业务。

本包不读取YAML、不安装进程全局store，也不选择Web状态映射。宿主可在[napp资源目录](../napp/README.md)以精确IdempotencyStore接口登记，并在Handle.Use内同步使用；目录排干不代表外部业务副作用已经完成。
