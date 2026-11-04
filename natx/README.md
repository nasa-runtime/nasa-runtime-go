# natx

通过显式 `context.Context` 传播本地 SQL 事务。嵌套调用共享同一笔物理事务；即使外层忽略嵌套错误，也不能提交其中的部分写入。业务失败与物理回滚失败分别保留，COMMIT 回包丢失时保留未知结果，不自动重跑闭包。

## 初始化与使用

宿主创建并配置 `*sql.DB`，设置连接数量、连接寿命与驱动 I/O 超时，完成启动时的连通性检查后调用 `natx.Init(db)`。池由宿主拥有，`natx` 不负责创建或关闭。`Init(nil)` 停止新的默认事务；已有事务仍使用原连接，不能据此立即关闭旧池。

```go
err := natx.Run(ctx, func(txCtx context.Context) error {
    conn, err := natx.MandatoryConn(txCtx)
    if err != nil {
        return err
    }
    _, err = conn.ExecContext(txCtx,
        "INSERT INTO payment_intent (id, amount) VALUES (?, ?)", id, amount)
    return err
})
```

`Run` 使用 REQUIRED 传播：带事务的 context 加入现有事务；否则从默认池开始事务。DAO 必须传递 `txCtx` 并通过 `Conn` 或 `MandatoryConn` 取得连接。`MandatoryConn` 在事务缺失或关闭时拒绝；`Conn` 在事务外允许池的 autocommit，因此关键写入宜使用前者。SQL 占位符由数据库驱动决定。

## 结果与恢复责任

外层 `Run` 返回 nil 表示 `Commit` 已成功返回。内层返回 nil 只表示该闭包正常结束，最终提交仍由最外层决定。

| `RunError.Kind` | 已知事实 | 调用方责任 |
| --- | --- | --- |
| `InfrastructureFailure` | 没有执行业务闭包 | 处理输入、池或事务建立失败 |
| `BusinessRollback` | 业务要求回滚，且 Rollback 成功返回 | 通过 `errors.Is/As` 读取原业务原因 |
| `RollbackOnly` | 嵌套失败使整笔事务只能回滚，且 Rollback 成功返回 | 同时保留 `ErrRollbackOnly` 与首个嵌套原因 |
| `RollbackFailure` | 物理回滚没有获得成功确认 | 同时检查 `Cause`、`RollbackError`；不能宣布已回滚 |
| `CommitFailure` | Commit 返回错误，结果为 `CommitUnknown` | 保留原业务身份，通过持久事实查证；不自动重放、退款或 ACK |

通用 `database/sql` 入口没有足够的驱动协议证据区分 COMMIT 明确拒绝与回包丢失，所以所有 Commit 错误均保守归为 Unknown。`CommitRejected` 定义了明确拒绝的结果类别，当前默认入口不会产生这一类别。错误中的 `CommitNotAttempted` 仅表示本入口没有调用 Commit，不证明回滚成功。

错误默认格式化只显示稳定分类；`Cause`、`RollbackError` 与 panic 原值可能包含驱动或业务敏感信息，应按业务规则脱敏。可恢复的业务拒绝使用返回 error；panic 在回滚确认后原样传播，回滚失败则传播保存原值与 `RunError` 的 `PanicError`。

## 生命周期与边界

业务闭包顺序组织事务操作，必须等待所有子调用、关闭 Rows 和 Stmt 后返回。禁止将事务句柄逃逸到后台，或断言为 `*sql.Tx` 后自行 Commit/Rollback。已返回的事务 context 不能用于启动新事务，也不会回退到新安装的池。若外层退出时仍有已进入的嵌套调用，框架先停止嵌套准入、等待其退出，再强制回滚；这不提供任意后台 SQL 的监督或强制终止。

BeginTx 使用原 context，驱动与标准库共同控制取消。Commit 没有独立的 context 接口，框架不会另起 goroutine 等待一小段时间后就释放责任；必须由驱动 I/O 期限保证物理调用可收敛。标准库可能在取消后异步开始回滚，此时额外调用 Rollback 得到的 `sql.ErrTxDone` 不包含那次回滚的最终结果，按 `RollbackFailure` 保留不确定性；返回该错误也不保证标准库的自动回滚已经结束。

`runtime.Goexit` 会执行回滚收尾，但没有返回错误通道，业务闭包不得用它表达事务结果。本包不提供跨库原子提交、自动重试或提交后通知；外部 HTTP 调用与数据库写入也不会因处于同一闭包而成为一个原子事务。
