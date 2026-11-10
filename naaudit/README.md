# naaudit

用结构化事实记录谁在何时对什么资源执行了什么动作及其结局，并统一映射为 Outbox 事件。
审计事实与普通运行日志分开：本包提供不可变事件、有限正文、[有界同步接纳](SINK.md)和写入合同，实际持久性、同业务
事务原子性与后续投递由具体写入端及宿主事务边界承担。

导入 `nasa/naaudit`，包名 `naaudit`。本包不拥有数据库、调度器、连接池或全局应用状态。

## 创建与映射

```go
event, err := naaudit.NewAuditEvent(naaudit.AuditEventConfig{
    Actor: "operator:42",
    Action: "user.role.grant",
    Resource: "user:7",
    Outcome: naaudit.Success,
    OccurredAtMillis: occurredAtMillis,
    Context: map[string]string{
        "request_id": "request-42",
    },
})
if err != nil {
    return err
}
outboxEvent, err := event.IntoOutboxEvent()
if err != nil {
    return err
}
return writer.Append(ctx, outboxEvent)
```

writer 的具体实现决定同步接纳、持久追加及事务边界，不能从 Append 的通用接口推断已经提交。
需要与业务原子提交时，使用遵守 `TransactionalAuditSink` 的同源实现，加入当前业务事务，
并由最外层事务结果决定是否确认业务输入；不能以异步 logger 代替持久审计。

执行者身份、事实真实性、动作授权与脱敏由业务入口负责。本包不读取当前时间，
OccurredAtMillis 完整保留 uint64 毫秒，包括零和最大值，不通过浮点数编码。Success 与 Failure
分别编码为 `success` 与 `failure`，其它 Go 整数及零值拒绝，不猜测业务结局。

## 不可变事实与容量

构造先验证再复制原字段及 Context。原声明、Snapshot 返回的 map、派生事件或 JSON 返回字节
的后续修改都不改变原事件。WithContext 返回新事件，相同键覆盖原值，不消耗新的键额度。

| 字段或集合 | 上限 |
| --- | --- |
| Actor | 1 至 190 UTF8 字节，与 Outbox 聚合标识边界一致 |
| Action | 1 至 128 UTF8 字节，与 Outbox 事件类型边界一致 |
| Resource | 1 至 4096 UTF8 字节 |
| Context | 最多 64 个不同键 |
| Context 键 | 1 至 128 UTF8 字节 |
| Context 值 | 0 至 4096 UTF8 字节 |
| 完整 JSON 正文 | 转义后最多 1MiB |

所有文本必须是合法 UTF8 且不含 NUL；合法空白、大小写和 Unicode 原字节保留，不做 trim、
归一化或自动脱敏。字段声明非法返回 ErrInvalid，集合或完整编码越界返回 ErrCapacity。
这些显式容量和身份检查比允许任意字段的审计声明更严格，非法输入不会被转换为空正文。

actor、action、resource 和 context 只能保存可安全持久化的业务信息。不能把 token、secret
或敏感请求正文放入这些字段；普通格式化 AuditEvent 只输出固定类型摘要，显式 Snapshot 与
MarshalJSON 才交付事实。本包不提供签名、防篡改存储或权限认证。

## JSON 与 Outbox 身份

原始正文按 actor、action、resource、outcome、occurred_at_millis、context 的固定顺序编码，
Context 键按 UTF8 字节升序。字符串只转义 JSON 必需字符，保留 HTML 字符和 Unicode 分隔
字符的原编码。直接 MarshalJSON 交付独立原始字节；标准 JSON 编码器嵌套事件时可能重新
转义，Outbox 正文以 IntoOutboxEvent 交付的字节为准。

事件不接受 JSON 反序列化，UnmarshalJSON 明确拒绝且保持原事件不变。业务先解析、核实并
脱敏输入，再显式创建事件，不能把标准解码器忽略私有字段的表面成功当作有效审计事实。

映射固定为 aggregate_type=`Audit`、aggregate_id=Actor、event_type=Action，payload 为完整
审计 JSON。每次转换产生新的 UUID，traceparent 为空，租户为 `system`。Context 中即使存在
tenant 字段，也只是一条审计事实，不能提升为 Outbox 的受信租户归因。

需要重投同一个 Outbox 事件时，先转换一次，再保留返回的 EventID 和原正文；反复调用转换
会生成不同事件身份。下游仍按 EventID 幂等去重，不从可靠投递路径推断外部恰好一次。

零值及空 AuditEvent 不能映射有效消息。随机身份来源失败时返回 AuditWriteError，不交付
事件；默认摘要固定为 ErrWrite。errors.Is 可识别固定分类，显式 Unwrap 保留原原因供宿主
核对；普通诊断不会展开 SQL、凭据、正文或任意宿主错误方法，也不按错误文本判定提交结果。

## 写入合同

AuditSink.Record 接收原 context 与不可变事件，必须同步完成实现声明的接纳条件后返回。
通用合同不自动承诺持久化、事务提交或下游投递成功。

TransactionalAuditSink.RecordTransactional 必须使用原来源已经活跃的业务事务。事务缺失、
来源不符、声明非法或追加失败都应拒绝并撤销原提交资格，不能忽略失败后提交局部业务。
nil 只说明事务内追加及必要通知登记完成，最外层提交与真实驱动收尾仍归宿主负责；提交
未知时保留业务输入责任，不自动重执原业务。
