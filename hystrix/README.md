# hystrix

提供同步函数和 HTTP 处理的并发隔离、等待超时、滚动计数及指标流。导入 `nasa/hystrix`。当前没有 circuit breaker 的打开、半开与恢复状态机，也不是请求速率令牌桶。

## 初始化与执行

创建稳定且共享的 `NewCommand(Options)`，通过 `Run(ctx, fn)` 执行业务；HTTP 使用 `Middleware(options)`。`InitIsolation(rules, contextPath)` 与 `Dispatch` 提供路径规则接入，规则及全局命令目录由宿主控制，不应按请求动态创建无限命令名。

| Options | 语义 |
| --- | --- |
| `Name`、`Group` | 稳定命令身份和分组，空 Group 使用 default |
| `MaxConcurrent` | 正值限制真实执行数，0 不限制；满载立即拒绝 |
| `Timeout` | 正值限制等待，0 不设置组件超时 |
| `TPS` | 指标权重，0 不计入总 TPS |
| `RejectBody`、`TimeoutBody` | 非空时使用 HTTP 200 自定义正文；空值使用 429/504 |

## 责任与失败边界

超时或调用者取消等待后，正文可以仍在执行；并发额度直到真实退出才归还。超时不能证明 SQL、HTTP 或其它远端操作没有生效，不自动重试。通用 Run 的 panic 形成 `PanicError`，HTTP 路径保留对应异常传播边界。

限时 HTTP 路径缓冲响应，不适合流式下载、SSE 或依赖 Flusher 的场景；宿主另行限制响应字节量。MaxConcurrent 不是总进程内存上限。

## 生命周期与观测

`Command.Stop()` 停止命令的周期日志任务，不是业务准入关闭与全部在途排干。应用负责先停止请求并等待实际处理退出。滚动响应结果统计反映等待者观察，真实执行并发单独计量；它们不能混成“超时即执行结束”。指标流的接入见 [stream.go](stream.go)，管理端点应由宿主限制访问。

当前没有完整的 napp 命令目录 adapter，不自动读取 Rust 的 `hystrix.*` YAML。配置通过 Options 和 IsolationRule 显式传入。

[部署边界](../docs/deployment.md) · [运维](../docs/operations.md)
