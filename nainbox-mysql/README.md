# nainbox-mysql

在原 MySQL 业务事务内持久竞争消息唯一标记，使消费去重与本地业务共同提交或回滚。只有目标消息
复合主键冲突、且同事务精确锁定读取确认原标记，才返回 Duplicate；其它约束或 SQL 失败继续拒绝。
导入 `nasa/nainbox-mysql`，包名 `nainbox_mysql`。需要统一输入确认边界时，使用[泛型 Process](PROCESS.md)拥有根事务，只在提交确认后交付 Applied 或 Duplicate。
[独立保留清理](RETENTION.md)按重投视界保留标记，在原物理会话持锁下逐批删除到龄记录。

## 接入原事务

宿主用 `github.com/go-sql-driver/mysql` 配置连接池、TLS、网络期限与会话字符集，再创建固定命名的
`natx.Source`。先通过显式迁移执行 `Schema` 或等价 DDL，再在独立 context 中准备 store：

```go
inbox, err := nainbox_mysql.NewMySQLInbox(ctx, nainbox_mysql.Config{
    Source: source,
    MaxOperations: 32,
})
if err != nil {
    return err
}
err = source.Run(ctx, func(txCtx context.Context) error {
    claim, err := inbox.Claim(txCtx, "order-projection", messageID)
    if err != nil {
        return err
    }
    if claim.ShouldProcess() {
        return applyBusinessChange(txCtx)
    }
    return nil
})
if err != nil {
    return err
}
return acknowledgeInput(ctx)
```

业务 DAO 使用同一个 source.Conn(txCtx)。Claim 要求已有活跃同源事务，缺失返回 natx.ErrNoTx，
不创建独立事务或回退到其它池；独占 Session context 同样拒绝。重复时跳过业务，首次时在原事务
完成业务，**只有最外层 Run 明确返回 nil 后才确认输入**。Claim 的 nil 只证明当前事务内语句完成，
不能当作外层提交凭证；同一尚未提交事务再次 claim 自己已经写入的标记，也可能得到 Duplicate。

原事务回滚后，标记与业务都撤销，后续重投可重新取得。外层 COMMIT 应答丢失时，服务端可能已经
同时提交标记与业务；原消息保持未确认，重投由持久标记吸收，不自动重执原事务。可通过 errors.As
保留的 natx.RunError 区分 CommitUnknown、回滚失败等原证据。需要通用已提交结果类型时参阅
[Inbox 核心合同](../nainbox-core/README.md)及[Process](PROCESS.md)，Claim 自身不交付已提交的 InboxProcess。

受管应用可通过 `napp.BindSQLTransactions` 取得 SQLTransactionBinding 作为 Source，长期对象保存
原绑定。先保护输入并排干全部真实业务及资源借用，再关闭来源和宿主持有的池；绑定退役后不能按
同名来源重新绑定。store 没有全局安装、后台任务、独立 Close 或池关闭权。

## 身份与重复证据

consumerName 跨副本与重启稳定，messageID 由来源提供并跨重投不变，分别为 1 至 128、1 至 190
字节的合法 UTF-8，无 NUL 和首尾 Unicode 空白。内部空白、大小写与 Unicode 字节原样保留，不做
trim 或归一化。认证、租户边界和命名空间权限由宿主确定，来源不能任意自报其它业务的 consumer。

INSERT 使用数据库 CURRENT_TIMESTAMP(6) 显式记录 processed_at，要求恰好一行。重复仅识别
INSERT 直接返回的原生 MySQLError：Number 为 1062，封闭索引后缀为 PRIMARY 或
inbox_message.PRIMARY。普通错误文本、其它表主键或其它唯一索引均不吸收。

原生驱动没有独立约束字段，因此该后缀识别仍须补齐同事务 `FOR UPDATE` 的 BINARY 精确身份读，
验证完整 consumerName、messageID 及字节长度。锁定读看到当前持久状态，不能用 REPEATABLE READ
旧快照推断并发标记不存在。目标行缺失、身份不符或读取失败返回 ErrDuplicateEvidence，不变成
Duplicate。不会将一个宽松排序下等价、原字节不同的消息误认为已经消费。

多个副本竞争同一标记时，InnoDB 唯一约束决定先后，失败或等待取消不代表首次消费者已经提交。
重复仅跳过本原子域业务；外部 HTTP 和消息发布仍须目标幂等键或同源 Outbox，不能从 Inbox 推断
外部恰好一次副作用。

## 结构与配置边界

Schema 创建 InnoDB 的 inbox_message：consumer_name VARCHAR(128)、message_id VARCHAR(190)、
processed_at TIMESTAMP(6)，三列均非空；复合主键为 consumer_name,message_id；另有
inbox_message_retention_idx(consumer_name,processed_at)。身份列使用 utf8mb4_bin，时间默认
CURRENT_TIMESTAMP(6)，不随更新改变。保留索引供独立持久治理使用，Claim 不执行标记清理；显式执行入口见[保留清理](RETENTION.md)。

构造只读验证会话 client/connection/results 均为 utf8mb4、InnoDB、完整三列的类型、长度、精度、
可空性及默认规则，身份列固定 utf8mb4_bin、无生成或额外行为；主键要求完整两列、正确键序、
升序 BTREE，拒绝前缀主键或额外唯一索引。其它非唯一索引不影响 Claim。缺表或不兼容结构拒绝，
不会隐式建表或改变现有排序。共享参与者须使用一致结构，宽松默认 collation 需先显式迁移。

检查不完整审计触发器、权限或全部会话参数。运行期间不得安装改写标记或业务副作用的触发器，
改变表结构、字符集、数据库、唯一约束或事务语义；同一来源所有连接必须采用一致配置。已有
标记删除会重新开放窗口外重投，保留期至少覆盖业务声明的最大重投视界，详见[保留合同](../nainbox-core/RETENTION.md)。

## 容量、取消与观测

MaxOperations 为 1 至 1024，store 值副本共享真实操作额度，覆盖 SQL、结果读取及最终日志。
满额立即 ErrCapacity，没有内部等待队列。原来源另限制全部事务的容量；Claim 返回后，外层业务
与最终提交或回滚仍由原 Source 承担，InFlight 为 0 不代表外层事务已经退出。

非法参数、容量、来源或 SQL 拒绝会使已有事务 rollback-only，即使宿主忽略错误也不能提交局部
业务。来源固定原 Identity 代际，不接受跨来源、同名新代际或已经关闭的事务。取消不为步骤续期，
实际驱动、defer 或日志尚未退出时不归还操作额度，不把等待超时当作执行完成。

错误默认使用核心 ErrStore 安全摘要，errors.Is/As/Unwrap 为授权宿主保留 ErrInvalid、ErrCapacity、
ErrSchema、ErrDuplicateEvidence 及原 natx/驱动证据。日志借用 nalog.For("nainbox-mysql")，准备
完成与恢复 INFO，容量 WARN，执行失败 ERROR，执行前取消 INFO；事务内 claim 完成仅为 DEBUG，
不冒充持久提交。固定有限来源记录抑制数与恢复，日志不带连接、consumer、messageID、SQL、业务
正文或原错误材料，输出不持控制锁。日志异常不自动重执 SQL，完整任务监督仍由宿主承担。
