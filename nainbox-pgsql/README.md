# nainbox-pgsql

在固定 PostgreSQL 原业务事务内持久保存 Inbox 消费标记，使消息重投与本地业务副作用共同提交或
回滚。冲突只指向命名消息主键，重复再以原事务精确锁定读取确认；其它唯一约束、检查约束与 SQL
失败不会冒充已经消费。导入 `nasa/nainbox-pgsql`，包名 `nainbox_pgsql`。
[独立保留清理](RETENTION.md)按重投视界保留标记，在原物理会话持锁下逐批删除到龄记录。
需要统一输入确认边界时，可用[泛型Process](PROCESS.md)拥有根事务，明确提交后才交付Applied或Duplicate。

## 连接与原事务

宿主使用 `github.com/lib/pq` 或 `github.com/jackc/pgx/v5/stdlib` 配置连接池、TLS、网络期限、编码及
连接寿命，再创建命名 natx.Source。迁移先执行 Schema 或等价 DDL，然后在独立 context 准备 store：

```go
inbox, err := nainbox_pgsql.NewPostgreSQLInbox(ctx, nainbox_pgsql.Config{
    Source: source,
    MaxOperations: 32,
})
if err != nil {
    return err
}
return source.Run(ctx, func(txCtx context.Context) error {
    claim, err := inbox.Claim(txCtx, "order-projection", messageID)
    if err != nil {
        return err
    }
    if claim.ShouldProcess() {
        return applyBusinessChange(txCtx)
    }
    return nil
})
```

业务 DAO 必须使用同一个 source.Conn(txCtx)。Claim 要求已有活跃同源事务，缺失为 natx.ErrNoTx，
不创建独立提交或回退其它池。Session context、跨来源、同名新代际及已关闭事务均拒绝。参数、容量、
来源或 SQL 失败会使已有事务 rollback-only，即使业务忽略错误也不能提交部分意图。

Claim 返回 nil 仅证明事务内语句完成。Claimed 允许在原事务继续首次业务，Duplicate 必须跳过业务；
同一未提交事务也能再次 claim 自己已经写入的标记而得到 Duplicate。只有最外层 Run 明确提交后
才能确认输入，不能据 Claim 裁决提前 ACK。业务失败、panic 或 Goexit 由原事务内核完成实际回滚，
标记不脱离业务提前持久化，后续重投仍可重新取得。

受管应用可将 napp.BindSQLTransactions 取得的 SQLTransactionBinding 作为 Source，长期 store
保存原绑定。准备只读验证，不执行 DDL、注册全局任务、取得池关闭权或提供独立 Close。宿主先保护
输入、排干实际业务及完整资源借用，再关闭来源和自己持有的池；旧绑定不能转向同名新应用。

## 稳定身份与冲突裁决

consumerName 跨副本与重启保持稳定，messageID 由来源提供且跨重投不变，分别为 1 至 128、1 至
190 字节的合法 UTF-8，无 NUL、无首尾 Unicode 空白。内部空白、大小写和 Unicode 原字节保留，
不 trim 或规范化。数据库身份比较使用 TEXT COLLATE C；认证、租户边界及命名空间权限由宿主承担。

INSERT 显式以数据库 clock_timestamp 的非负 epoch 毫秒记录 processed_at_ms，使用
`ON CONFLICT ON CONSTRAINT inbox_message_pkey DO NOTHING`。恰好插入一行才返回 Claimed；
零行时在同一事务 FOR UPDATE 读取精确 consumerName/messageID 并核对完整字节长度，证据存在
才返回 Duplicate。其它回执拒绝，目标行缺失、读取失败或长度不符为 ErrDuplicateEvidence。

不同唯一约束的 23505、CHECK、序列化、死锁或连接错误均不被目标 ON CONFLICT 吸收；不依据错误
文本推测重复。多个副本竞争同一标记，由主键及事务提交决定先后，只有一个首次事务能提交业务。
更严格隔离级别可能产生序列化失败，调用者须处理原事务裁决，不能把失败当作重复成功。

## 共享结构

Schema 固定创建 public.inbox_message：consumer_name 与 message_id 为非空 TEXT COLLATE C，
processed_at_ms 为非空 BIGINT，默认来自数据库 epoch 毫秒；主键固定命名 inbox_message_pkey，
顺序为 consumer_name,message_id，另有 inbox_message_retention_idx(consumer_name,processed_at_ms)。
运行 SQL 显式限定 public，不依赖会话 search_path。Claim 不清理标记。

构造验证 UTF8 客户端与服务端编码、永久普通表、无继承父子、无 RLS 或强制 RLS，核对完整三列的
内建类型、非空、C 排序及命名空间，无 identity 或生成表达式。目标主键要求完整两列、正确键序、
有效、就绪、存活、非延迟且即时的升序 BTREE，默认运算类和 collation 与原列一致。缺表、错误
约束目标或不兼容结构拒绝，不隐式创建或改变现有数据。

额外唯一约束允许存在，但其冲突仍为失败。检查不完整审计 DEFAULT、CHECK、触发器或权限；共享
参与者须维护完整表合同，不能在运行期间改变结构、编码、数据库或安装改写标记与业务的触发器。
清理标记会重新开放窗口外重投，应由持久治理按[保留合同](../nainbox-core/RETENTION.md)维持窗口。

## 容量与失败责任

MaxOperations 为 1 至 1024，store 值副本共享 SQL、读取和最终日志的实际操作额度。满额立即
ErrCapacity，没有内部等待队列；Source 另限制全部事务容量。Claim 返回后的外层业务与最终提交
仍由原 Source 承担，store.InFlight 为 0 不证明外层事务已经结束。

错误默认使用核心 ErrStore 安全摘要，通过 errors.Is/As/Unwrap 保留 ErrInvalid、ErrCapacity、
ErrSchema、ErrDuplicateEvidence 及原 natx/驱动证据。COMMIT 被明确拒绝保留 CommitRejected；
应答丢失保留 CommitUnknown，源端可能已经同时提交标记与业务，原消息须持续重投并由 Inbox
吸收，不能根据错误重执业务或伪造输入确认。回滚或 SDK 清理未确认同样保留原失败。

原预算不按步骤续期，取消不能使实际驱动、defer、读取或日志提前成为已完成。固定有限日志门禁
记录准备与恢复 INFO、容量 WARN、执行失败 ERROR、执行前取消 INFO，事务内 Claim 完成仅为
DEBUG。诊断使用 nalog.For("nainbox-pgsql") 的 Context 方法，继承显式业务 TaskID；不记录消息
身份、SQL、连接或原错误材料，不按任意 consumer 建立日志状态。日志异常不自动重新执行 SQL，
实际观察退出前保留操作额度。

Inbox 只保护同一数据库事务内副作用，外部 HTTP 或消息发布仍须目标幂等键或同源 Outbox。当前
Claim入口由调用方明确持有外层事务及输入确认责任，[Process](PROCESS.md)统一根事务和提交裁决；核心已提交结果类型的边界见[Inbox 核心](../nainbox-core/README.md)。
