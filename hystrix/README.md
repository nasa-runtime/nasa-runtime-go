# hystrix

提供同步函数和 HTTP 处理的并发隔离、等待超时、滚动计数及指标流。导入 `nasa/hystrix`。当前没有 circuit breaker 的打开、半开与恢复状态机，也不是请求速率令牌桶。

## 初始化与执行

创建稳定且共享的 `NewCommand(Options)`，通过 `Run(ctx, fn)` 执行业务；HTTP 使用 `Middleware(options)`。`TryInitIsolation(rules, contextPath)` 与 `Dispatch` 提供路径规则接入，宿主应在开放请求前检查初始化错误。规则及全局命令目录由宿主控制，不应按请求动态创建无限命令名。

| Options | 语义 |
| --- | --- |
| `Name`、`Group` | 稳定命令身份和分组，空 Group 使用 default |
| `MaxConcurrent` | 正值限制真实执行数，0 不限制；满载立即拒绝 |
| `Timeout` | 正值限制等待，0 不设置组件超时 |
| `TPS` | 指标权重，0 不计入总 TPS |
| `RejectBody`、`TimeoutBody` | 非空时使用 HTTP 200 自定义正文；空值使用 429/504 |

## 责任与失败边界

隔离配置最多 65536 条，输入模式最长 4096 字节，规则 MaxConcurrent 为 0..1048576，TimeoutMs 不得超出 time.Duration 能表示的毫秒范围。contextPath 为空或绝对路径前缀，最长 4096 字节；匹配时只按完整路径段移除。目录形式模式追加星号，同模板共享命令，不按具体请求路径扩展命令数量。

首次非空初始化在解析前进入保护态，全部规则成功后原子发布。非法模式、规范化重名、覆盖同一路由节点的冲突或无效容量/期限会返回 `ErrInvalidIsolation`，不安装部分规则；准备或失败期间 Dispatch 返回 503，有效重试后解除保护。没有配置过规则时继续放行，普通未命中也不额外隔离。`InitIsolation` 保留无返回值兼容入口，失败同样进入保护态并记录日志。

并发准备返回 `ErrIsolationBusy`，已安装后的非空替换返回 `ErrIsolationInitialized`，不支持动态热替换。空规则不清除已经进入的保护态或已安装表。已安装表出现匹配结果与容量配置不一致时先保护整表，后续请求返回 503，不能据此推断已经开始的请求被取消。配置准备拒绝和表不一致为 ERROR，忙或重复安装为 WARN，完整生效与有效重试恢复为 INFO；日志只包含有限原因、table_id、数量和抑制数。

超时或调用者取消等待后，正文可以仍在执行；并发额度直到正文及终态日志真实退出才归还。超时不能证明 SQL、HTTP 或其它远端操作没有生效，不自动重试。通用 Run 的 panic 形成 `PanicError`，HTTP 路径保留对应异常传播边界。限时通用执行中正文 Goexit 返回 `ErrExecutionExited`；不限时 Run 保留 Goexit 对调用 goroutine 的退出语义，同步记录异常退出并归还真实名额。

限时 HTTP 路径缓冲响应，不适合流式下载、SSE 或依赖 Flusher 的场景；宿主另行限制响应字节量。MaxConcurrent 不是总进程内存上限。

## 生命周期与观测

`StartManagedRuntime` 独占进程级命令目录和集中周期观察。目录默认 256 项，可配置为 1 至 4096。`runtime.Command(options)` 按名称和分组注册命令，每项最多 128 字节，重复或超量返回错误。`NewCommand` 和 `Middleware` 在受管期间同样归入当前目录。受管入口拒绝的命令在执行时返回错误或 HTTP 503。

`ManagedRuntimeOptions.Isolation` 与 `ContextPath` 固定本代路由规则。命中规则后，已匹配的 chi 业务模板拥有独立的并发与统计，缺少宿主模板时使用规则模式。同一模板内的动态 ID 共用一个命令。`runtime.Dispatch(next)` 固定当前代，`Dispatch(next)` 每次请求取得当时的全局表。运行时关闭时，已保存的原代入口返回 503。受管规则路径最多 512 字节，每条规则最多 65536 个并发及 3600000 毫秒等待。

`runtime.StopAdmission()` 永久撤销本代新命令和业务准入。`runtime.Close(ctx)` 等待已接纳的正文、终态日志、构造和周期任务真实结束，再注销指标目录。关闭等待超时后可继续等待，下一代在原代排干前拒绝安装。旧句柄始终绑定原代。

并发拒绝和等待超时依次使用本命令 `RejectFallback` 或 `TimeoutFallback`、相应静态正文、本代或独立全局处理器、内置 429 或 504。回调收到固定命令身份与原结局，构造一个最终响应或选择内置响应。终态处理不会重新执行请求。超时时已开始的正文仍可能实际完成。

受管应用通过 `ManagedRuntimeOptions.Fallback` 固定本代终态处理器，独立部署可用 `InstallGlobalFallback` 单次安装进程级处理器。间接调用需要传递回调收到的 context，全局链再次进入自身时使用内置响应。全局回调异常时同样使用内置响应。Dashboard 的降级统计独立于主请求数、延迟和 TPS。

`NewCommandSlot` 保存固定命令声明。`ManagedRuntimeOptions.CommandSlots` 在启动时整体检查并装配代码命令，供 `slot.Get()` 取得当前代实例。一个代次只创建一个槽实例，已绑定过受管代的槽在两代之间拒绝执行。旧命令在新代安装后仍保持关闭。首次用于独立模式的槽复用一个进程级命令。

独立命令的 `Command.Stop()` 通知自己的周期日志任务停止，`WaitLogs(ctx)` 可重复等待该任务和停止、完成事件实际退出。受管命令的 `WaitLogs(ctx)` 观察原代集中任务，整体排干由运行时负责。滚动响应结果统计反映等待者观察，真实执行并发单独计量。指标流的接入见 [stream.go](stream.go)，管理端点应由宿主限制访问。

`NewMetricsSource` 读取进程中的 `nafana_*` 接口指标，`runtime.MetricsSource()` 将同一合同固定到原受管代次。两个入口都可交给中立 `Reader` 出口，启动时预留完整命令、路由和直方图容量。指标保留主请求结果、降级、加权 TPS、真实执行并发、滚动和累计峰值、配置预算以及路由元数据。原调用取消与命令超时分开记录，取消和并发拒绝均不进入执行延迟分布。受管读者在原代实际退出后只交付空样本。

`StreamHandler()` 立即输出首轮 SSE，随后每秒采样。响应必须支持 `FlushError` 或 `http.Flusher`，允许最多 64 层 `Unwrap`；不支持时返回 500。编码失败、短写、写入或刷新错误终止整个连接循环，不在失败连接上继续采样。主动取消不记 ERROR；期限耗尽、刷新不支持和 I/O 失败为 WARN，编码或异常退出为 ERROR。固定故障类别限频，后续完整输出记录 INFO 健康观察和抑制数；该观察不表示旧连接重试成功。普通连接开关仅 DEBUG，日志仅带 stream_id 和有限原因，不带请求路径、配置名称或原始错误。

采样和写入在 handler 内同步执行，不创建脱离请求的写入 goroutine。取消会阻止后续写入，但已进入的 Write/Flush 和终态日志必须真实返回；宿主负责连接数量和实际写入期限。流失败后先停止 ticker，再记录终态。命令目录锁不覆盖协议或日志 I/O，响应目标 panic 仍向调用者传播，Goexit 仍退出当前 goroutine，两者均记录分类事件。

命令事件与周期延迟日志统一使用 `nalog.For("hystrix")`。`Command.ID()` 对应日志中的进程内 owner_id，受理调用另用 call_id 关联等待结束和迟到终态；这两个身份不跨进程持久保留。组件不自动记录名称、分组、路由、错误、panic 或响应正文；配置名称与 `SetPath` 路由仍由指标流显式展示，快照中 path 和 ownerId 可供宿主关联。

命令创建、容量恢复、后续正常执行、迟到成功和周期日志实际结束为 INFO；容量拒绝、期限耗尽为 WARN；业务失败、HTTP 5xx、panic、异常退出为 ERROR，主动取消为 INFO。固定类别限频并保留抑制数，恢复只表示后续调用成功，不证明先前失败或未知副作用已撤销。响应等待与真实执行是两个事件边界；日志不持命令目录锁，HTTP 超时先撤销缓冲响应写入资格，再记录等待事件。同步输出可能延长调用返回，但不会提前释放正在输出终态的执行名额。

[部署边界](../docs/deployment.md) · [运维](../docs/operations.md)
