# natx-sqlite

为 SQLite 本地私有文件提供独占文件权威、稳定 owner 锁和原生连接的真实生命周期管理。导入 `nasa/natx-sqlite`，包名 `natxsqlite`。可在同一文件权威下显式准备受检原生连接、读取实际能力并观察真实关闭；当前没有业务 SQL 数据源、连接池、事务、Mapper、迁移或备份 API。

## 文件权威

```go
owner, created, err := natxsqlite.AcquireFile(natxsqlite.FileOptions{
    Path:                    "./data/local.db",
    CreateIfMissing:         true,
    CreateParentDirectories: true,
})
if err != nil {
    return err
}
_ = created
if err := owner.Check(); err != nil {
    return err
}
return owner.Close(shutdownContext)
```

宿主持有 `FileOwner` 并负责显式关闭。`Path()` 交付规范父目录与原末级名称组成的绝对路径，只用于核对数据根，不授权绕过 owner 协议直接写库或另建原生连接。内部真实引用保活受管原生连接，不向业务开放任意延长或提前释放文件权威的接口；不能把本入口包在任意 SQL driver 外面就宣称已经取得原生生命周期保证。

文件路径最多 4096 字节，末级名称最多 200 字节，必须是有效 UTF-8；拒绝空白路径、控制字符、URI、内存库、query/fragment、目录尾分隔符及 `.`/`..` 末级。相对路径以调用时工作目录解析，保留合法名字中的空白，不做 trim。父目录先解析符号链接并固定实际 inode，主文件和锁都通过锚定目录的 `openat` 打开，末级明确不跟随符号链接。

父目录必须是真实目录且 group/other 不可写。主文件、`<name>.owner.lock` 和现存 `-wal`、`-shm`、`-journal` 必须属于当前账号、为普通单链接文件且无 group/other 权限。不会 chmod 既有材料。只有显式授权才以 0700 创建缺失父目录、以 0600 独占创建缺失主文件；主文件缺失且任一 sidecar 已存在时拒绝创建。`ReadOnly` 禁止两种创建授权，但仍可创建或使用稳定 owner 锁。

同一规范路径受进程登记及实际 OS 排他锁共同约束；进程最多持有 1024 个文件权威或未确认释放登记。稳定锁正常关闭后保留原 inode，不改名或删除。重新取得文件时继续竞争同一锁，不能通过删除锁文件完成交接。

## 检查、保护与关闭

`Check()` 计入实际文件访问引用，复验原父目录、主文件和稳定锁身份以及所有现存 sidecar。原生关闭可能删除 sidecar，对普通文件零链接旧快照只复查一次当前路径；当前已缺失可以接受，仍存在则继续严格检查。主文件和 owner 锁不使用该例外。

任一身份、权限、类型或检查 IO 失败都先永久停止本实例的新访问，再记录固定诊断。把同名文件恢复原样不能重新激活旧 owner。`StopAdmission()` 是无 IO 的短内存保护；没有真实引用时交接唯一实际收尾，有引用时继续持有文件锁和进程权威。每个实例最多保留 1024 个内部真实访问引用，停止与引用接纳共享门禁。

`Close(ctx)` 停止后观察同一收尾。期限或取消只结束本次等待，不能替代真实引用退出、文件关闭或终态日志完成；后续调用可继续观察原结果。只声明 `Deadline` 而没有定时通知的 context 也受实际期限约束。主文件验证句柄、目录句柄和最后的稳定锁依序实际关闭后，才解除进程登记。

关闭返回未确认时，保留进程登记及尚未释放的锁，不凭未知状态重复关闭原 fd 或允许同名新实例。Go 文件句柄已进入不可重试状态时，可能需要停止进程后重新建立权威。日志异常仍沿独立收尾完成物理责任；`ErrFileObservation` 表示关闭观察异常，不应把它当作锁仍被持有的证据。

`Snapshot()` 不执行 IO，只观察原实例的引用、停止、收尾、物理关闭、隔离与失败状态。`Closed` 表示文件释放实际确认；终态日志仍可能使 `Closing` 为 true，此时 `Close` 仍未完成。公开 owner 副本共享原实例，旧实例不能借同名新 owner 恢复访问；默认 fmt、JSON 和 slog 不自动展开路径或 fd。

## 原生连接与能力

```go
connection, err := natxsqlite.OpenConnection(
    startupContext,
    owner,
    natxsqlite.DefaultConnectionOptions(),
)
if err != nil {
    return err
}
capabilities, err := connection.Capabilities()
if err != nil {
    return err
}
_ = capabilities
if err := connection.Close(shutdownContext); err != nil {
    return err
}
return owner.Close(shutdownContext)
```

`OpenConnection` 同步调用固定的 Go 移植 SQLite 引擎接口，不经过 `database/sql`、driver 注册、任意 DSN、用户连接回调或 statement 缓存，不依赖 cgo。打开只允许原已存在文件，禁止引擎隐式创建、URI 解释、末级符号链接与 shared cache；原文件在打开前后复验。

`DefaultConnectionOptions()` 为 WAL/FULL、busy 1 秒、总打开预算 3 秒。显式策略只接受 WAL/DELETE、NORMAL/FULL/EXTRA，两个预算均须为正整毫秒且最多 60 秒。同一 `FileOwner` 首次准备即固定完整策略，后续连接须完全一致；既有数据库的日志模式必须已与声明相符，不自动转换。只有原 owner 明确新建且仍为空的主文件可初始化日志模式。DELETE/EXTRA 可通过显式选项选择。

准备会实际核对引擎最低 3.51.3、原主文件路径与只读权限，启用并回读 defensive，关闭双引号字符串和动态扩展加载；SQL 长度限制 1 MiB、单值长度限制 16 MiB。每连接启用外键、关闭 trusted schema/read uncommitted、使用内存临时存储，macOS 的 fullfsync/checkpoint_fullfsync 在持久模式初始化之前启用。JSON 查询及实际 TEMP INSERT RETURNING 均须成功，临时对象与 statement 完整关闭。只读连接还开启 query_only。所有策略回读及能力基线一致后，安装默认拒绝全部编译的原生 authorizer，交付前再复验原期限、取消与停止状态。

`Capabilities()` 返回实际确认的历史事实副本，关闭后仍可读取；它不授予 SQL、裸连接、数据库重绑定或关闭其它连接的权限。原生连接准备不是数据库完整性检查、备份或断电持久性证明。公开句柄副本共享原责任，fmt/JSON/slog 不自动展开路径或原生指针。

每个文件最多保留 64 个实际原生连接责任，正在准备或关闭的连接继续占容量。首次打开前同时取得原生引用和本次调用栈引用，实际打开、失败 defer 和日志退出之前不能交回文件权威。取消或期限会拒绝迟到交付，不承诺中断底层文件系统 IO；原期限在调用开始时固定，后续 context 回调不能延长它。宿主须保留总在途额度直到调用实际返回。

`ConnectionOwner.StopAdmission()` 是短内存停止；唯一收尾执行真实 `sqlite3_close`，成功才释放原生上下文，终态日志结束后归还文件引用。`Close(ctx)` 只观察这一真实责任，支持没有定时通知的 Deadline。未结束的 statement、BLOB 或 backup 会使真实 close 拒绝，不能用 `close_v2` 的延迟析构当作成功。关闭未确认时保留原生上下文、容量及文件权威，不自动重试未知析构；可能需要停止进程后重建。日志异常仍执行原生关闭，`ErrFileObservation` 与 `Snapshot().Closed` 分别表达观察异常和实际析构事实。

停止文件 owner 会禁止新连接；宿主还须逐个显式关闭已有 `ConnectionOwner`，文件 owner 才能完成关闭。原生关闭和日志未完成时，文件 `Snapshot().NativeConnections` 及真实引用仍保留，等待超时不使同名新实例取得文件。

## 部署与边界

仅支持 Linux/macOS 的可信本地文件系统；其它平台明确返回 `ErrFileUnsupported`。不提供 NFS、SMB、多主共享卷、Windows 锁、SQLCipher 或透明加密。所有参与者必须遵循稳定锁协议，同账号绕过协议改写文件或替换锁不在互斥保证内，检查只在受控边界发现身份失效，不能撤回已发生的外部写入。

数据库及 sidecar 必须来自可信应用，权限与 owner 锁不验证恶意数据库内容。`AcquireFile`/`Check` 本身不打开引擎、不检查 SQLite 格式；只有显式 `OpenConnection` 才执行上述受管准备。当前不开放业务 SQL 执行、流消费、连接借用、事务、维护或跨库事务能力。

日志借用 `nalog.For("natx-sqlite")`：取得、停止、释放及等待完成 INFO；竞争、容量和等待期限有限 WARN；非法材料、身份失效或关闭未确认有限 ERROR；普通观察取消 DEBUG。关闭期间的等待失败走 `nalog.Diagnostic` 独立 stderr，避免把等待诊断再次投递到尚未退出的 owner 普通输出路径。固定来源保留抑制及恢复事件，不记录路径、OS 错误正文或文件内容。保护先于日志，日志在控制锁外；等待结束不表示文件已释放，宿主仍须检查实际结果，底层日志 IO 本身不承诺硬实时中断。

[通用事务](../natx/README.md) · [应用生命周期](../napp/README.md) · [安全策略](../SECURITY.md)
