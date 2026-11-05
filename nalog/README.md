# nalog

提供基于 slog 的控制台输出、文件滚动和级别调整。导入 `nasa/nalog`，日志资源由宿主集中初始化与关闭。

## 初始化与使用

简单控制台使用 `Init()` 或 `InitWithDefault(level)`。`SetLevel` 调整运行级别。需要文件配置时使用 `DefaultLogConfig`、`TryBootstrap` 得到 `LogManager`，再 `Apply(config, context)`；返回错误的入口适合启动阶段拒绝无效路径。

`LogContext` 明确路径缺失时是仅控制台还是使用应用目录，不从组件名推断磁盘位置。`NewFileLogConfig(dir)` 可配置单文件大小、保留天数、总大小、错误文件分流和启动清理。

## 配置与运行

`LogConfig` 支持 YAML 解码，`Resolve` 给出最终配置与路径来源，但本组件不负责读取整个应用配置文件或全局热更新。`ParseByteSize` 解析支持的容量表达式，具体字段以 [config.go](config.go) 为准。

异步写入和滚动会使用进程与磁盘资源，宿主为日志目录设置访问权限、磁盘预算和外部轮转策略。不要将 token、连接串、业务 payload 或原始 panic 自动写入日志；日志属性也应脱敏。

## 关闭与边界

保留 `Guard` 或 `LogManager` 并在业务收尾后 Close。`DisableFileLogging` 关闭文件输出，不等于终止整个业务。共享 slog 全局设置会影响进程内调用者，应避免多个组件分别抢占全局初始化。

日志成功写入不证明业务事务提交，也不提供安全审计账本。错误、队列压力、磁盘空间和最终配置由宿主观察，不自动接入 napp 的统一 exporter。

[运维](../docs/operations.md)
