# 归档收据确认

OutboxArchive描述宿主提供的持久幂等归档端，ArchiveReceipt绑定原稳定EventID。ConfirmArchiveReceipt负责先重查、后按需写入并核对精确身份；它只确认归档事实，不提供归档存储、SQL删除、后台任务或清理权威。[MySQL保留角色](../naoutbox-mysql/RETENTION.md)和[PostgreSQL保留角色](../naoutbox-pgsql/RETENTION.md)在各自独立权威下使用匹配收据，再按终态、窗口和批准决定删除。

```go
receipt, err := naoutbox_core.ConfirmArchiveReceipt(roundCtx, event, archive)
if err != nil {
    return naoutbox_core.ArchiveReceipt{}, err
}
// receipt.EventID对应已确认归档的原事件；源行清理仍须原角色、终态、窗口及事务复验。
return receipt, nil
```

OutboxArchive包含两个同步方法：ReceiptOf(ctx,eventID)返回收据、是否存在及错误；Archive(ctx,event)按稳定身份幂等落地后返回收据。所有派生工作及defer必须在方法返回前完成。归档端必须保证同一稳定身份对应同一不可变业务内容，并承担持久性、鉴权、加密和冲突处理；收据只含身份，确认器不验证存储内容摘要或外部审批。

确认流程始终先调用ReceiptOf。存在时只核对收据，不再次写入；明确未归档才调用一次Archive。重查不可达、写入失败或结果未知都停止本次调用，不把错误当作未命中，也不立即重写或跳过事件。写入已经落地但回包丢失时，源事件仍保留；后续调用先重查，匹配收据可恢复确认而不重复写入。

收据身份必须与原EventID逐字节一致，空值、大小写变化、尾空格变化或其它事件的收据均返回ErrArchiveReceiptMismatch。参数与完整事件先验证，正文最多MaxPayloadBytes即1MiB；nil及类型化nil归档端拒绝。实际写入获得独立正文、trace和元数据副本，不重新生成身份或推导租户。调用完成前不得并发修改输入。返回的收据拥有独立的有界身份文本，默认与详细格式化不打印事件身份。

错误默认使用OutboxArchiveError及ErrArchiveUnconfirmed安全摘要，原证据通过errors.Is/As/Unwrap保留；参数拒绝仍可识别ErrInvalid。回调返回错误时忽略其附带的收据，失败交付零收据。日志不调用任意下游Error方法，不输出原错误、事件、租户、正文、trace或归档端材料。

原context贯穿重查与写入，不给每一步续期。重查消耗全部预算后不启动写入，忽略取消的真实方法与defer仍须等到退出；期限不是其工作已经停止的证据。回调迟到时本轮不交付收据，远端仍可能已归档，后续按原身份重查。身份在有效预算内已经核对的事实不会因最终诊断期间取消而撤回；nil只证明归档事实，不能代替后续SQL的原context、owner或终态检查。

确认后的日志实际退出前调用仍未结束。日志panic或Goexit可能阻止结果交付，源事件应继续保留并在下轮重查，不因诊断恢复而假定已删除或重写。确认INFO、四个固定类别的拒绝及恢复通过nalog.For("naoutbox-core")输出，不按事件或归档端创建日志状态。

每次直接调用只处理一个有界事件，没有跨调用互斥、全局并发配额或隐式队列。宿主应限制并行，并以完整受监督调用或资源借用覆盖回调及日志，再关闭归档依赖。[保留策略候选](RETENTION.md)另约束年龄、批次及轮次预算；收据本身不能证明事件已离开待投集合，死信删除还需独立批准和处置事实，任何删除都须由持久后端按同一原权威复验。
