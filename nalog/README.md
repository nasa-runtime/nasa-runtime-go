# nalog

提供基于 slog 的控制台输出、文件滚动和级别调整。导入 `nasa/nalog`，日志资源由宿主集中初始化与关闭。

## 初始化与使用

简单控制台使用 `Init()` 或 `InitWithDefault(level)`。`SetLevel` 调整运行级别。需要文件配置时使用 `DefaultLogConfig`、`TryBootstrap` 得到 `LogManager`，再 `Apply(config, context)`；返回错误的入口适合启动阶段拒绝无效路径。

`LogContext` 明确路径缺失时是仅控制台还是使用应用目录，不从组件名推断磁盘位置。`NewFileLogConfig(dir)` 可配置单文件大小、保留天数、总大小、错误文件分流和启动清理。

## 配置与运行

`LogConfig` 支持 YAML 解码，`Resolve` 给出最终配置与路径来源，但本组件不负责读取整个应用配置文件或全局热更新。`ParseByteSize` 解析支持的容量表达式，具体字段以 [config.go](config.go) 为准。

异步写入和滚动会使用进程与磁盘资源，宿主为日志目录设置访问权限、磁盘预算和归档备份策略。不要将 token、连接串、业务 payload 或原始 panic 自动写入日志；日志属性也应脱敏。

## 文件滚动与保留

活动文件为 `info.log` 和可选的 `error.log`。info 接收通过当前级别过滤的全量事件，error 另存 ERROR 事件的副本；ERROR 不是从 info 中移走。默认单文件阈值为 500 MiB、保留 30 天、每类归档上限 30 GiB，启动清理和错误分流默认开启，文件颜色默认关闭。

每次写入前检查本地日期与文件大小：跨日或已有内容加本次记录超过阈值时，归档为 `info_YYYY-MM-DD.i.log` 或 `error_YYYY-MM-DD.i.log`，然后写新的活动文件。空文件接纳完整首条，即使单条超过阈值也不拆分，后续写入再触发滚动。没有独立目录扫描计时器；无新写入时不主动滚动或清理。

候选文件打开只验证可写，不提前移动或清理旧日志。首次实际写入重新取得活动路径的句柄、大小、修改日期和归档序号，避免使用候选打开后已经被旧 writer 滚动的文件。开启启动清理时在此阶段清理；每次滚动后也执行保留策略。宿主必须保证目录只有一个实际写入 owner，并在同目录替换时串行交接。

保留策略先删除早于保留日期的归档，再按日期和序号从旧到新约束字节。info/error 分别核算，活动文件不计入归档上限，该配置不是整个目录大小的硬保证。只有对应类别、数字日期及序号规则的普通文件参与清理；目录、符号链接和其它命名文件保持原状。目录扫描、删除或滚动失败不等于策略已经达标；序号耗尽明确拒绝继续归档，不回绕覆盖。

## 关闭与边界

保留 `Guard` 或 `LogManager` 并在业务收尾后 Close。`Guard.StopAdmission()` 撤下仍属于本实例的文件槽位，同时停止所有 writer；`Wait(ctx)` 观察同一份真实排干，`CloseContext(ctx)` 合并两步。超时后可继续等待，不提前释放仍在写入、defer 或 Sync/Close 中的责任。复制 guard 共享原状态，旧 guard 不能撤下新 writer。

每个文件默认限制 128000 条尚未裁决记录、64 MiB 正文字节和 1 MiB 单条正文，数量及字节同时包含正在写入的记录。受理时复制正文，过载立即拒绝，不在队列外无限等待磁盘。容量不包含格式化临时空间、SDK 或调用者数据，不是 RSS 上限；普通日志不是无损审计通道。

`Guard.Snapshot()` 分别提供 Info 与可选 ErrorFile 的容量和结果。每个文件满足 `Accepted = Written + Failed + Pending`，RejectedFull/RejectedSize/RejectedClosed 区分拒绝。Accepted 只证明受理，Written 只证明底层完整写入返回成功；短写或错误计 Failed，部分内容可能已经写出。Err 保留首个写入原因及关闭错误；panic/Goexit 停止准入，残余记录明确计失败，异常正文不进入结果。

Drained 只表示执行责任已经退出，需要同时检查 Err/Failed 判断输出结果。`CloseContext` 和 `Wait` 返回写入与关闭失败；兼容 `Close()` 持续等待但无返回值，错误仍可通过原 guard 观察。文件内部失败使用独立 stderr 诊断，避免递归写入已经失败的队列。`DisableFileLogging` 只撤下全局文件输出，宿主仍须关闭原 guard。共享 slog 全局设置会影响进程内调用者，应避免多个组件分别抢占全局初始化。

日志成功写入不证明业务事务提交，也不提供安全审计账本。错误、队列压力、磁盘空间和最终配置由宿主观察，不自动接入 napp 的统一 exporter。

[运维](../docs/operations.md)
