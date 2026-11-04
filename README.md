# nasa-runtime-go

NASA 跨语言框架的 Go 组件，提供显式应用生命周期、有界本地任务、缓存、事务、Redis 协调与分区消费、长连接、日志、数值、密码工具和文件存储。

通过 `napp`、`nabudget`、`napart.Runner` 和 `nasched.Scheduler`，应用可以在全部组件准备成功后统一开放业务，并在任务真实退出后关闭命名资源。取消等待不会提前归还仍在使用的容量；关闭超时仍可再次观察剩余责任。见[受管本地任务说明](napp/README.md)。

Java、Rust 与 Go 按共同的身份、线协议和持久状态合同互通。组件名称与 Rust 对应；名称一致不代表全部能力已等价，混合部署需核对实际支持的协议与兼容配置。

当前 Go module 为 `nasa`，按下表导入。独立协议组件目录保留 Rust 名称 `naws-proto`，Go package 标识符使用 `naws_proto`；日期对应 `nabase::date`，位于 `nabase/date`。

| Rust 组件 | Go import | 当前能力 |
| --- | --- | --- |
| `nasa` | `nasa` | 模块文档入口 |
| `napp` | `nasa/napp` | 依赖计划、共享准入、命名资源和真实排干后的关闭 |
| `nabudget` | `nasa/nabudget` | 不可延长的请求期限、子预算与真实工作容量许可 |
| `nasaga-runtime` | `nasa/nasaga-runtime` | Saga Start/Get/Query/Audit client、有界 HTTP 传输、原始 Payload 与累计启动结果，package 为 `nasaga_runtime` |
| `nabase` | `nasa/nabase`、`nasa/nabase/date` | 通用响应与日期 |
| `cacheable` | `nasa/cacheable` | 本地与 Redis 两级缓存 |
| `natx` | `nasa/natx` | context 事务传播、rollback-only、回滚失败与提交未知分类 |
| `naweb` | `nasa/naweb` | HTTP 路由及媒体类型中间件 |
| `hystrix` | `nasa/hystrix` | 并发隔离、超时与指标流 |
| `napart` | `nasa/napart` | 进程内分区执行、显式受理凭据和有界 Runner |
| `nasched` | `nasa/nasched` | 本地调度、实例化 Scheduler 与时间轮 |
| `nadis` | `nasa/nadis`、`nasa/nadis/search`、`nasa/nadis/partition` | Redis 命令、锁、选主、搜索与分区消费 |
| `naws` | `nasa/naws` | TCP、WebSocket、Socket.IO 与 Redis 集群 |
| `naws-proto` | `nasa/naws-proto` | 消息编解码，package 为 `naws_proto` |
| `nalog` | `nasa/nalog` | slog、日志配置与滚动输出 |
| `nanum` | `nasa/nanum` | 定点、大整数与舍入工具 |
| `ncrypto` | `nasa/ncrypto` | 密码工具与兼容编码 |
| `naimg` | `nasa/naimg` | 图片压缩与缩放 |
| `naobject` | `nasa/naobject` | S3、文件、切片及视频处理 |

应用可按需使用最小生命周期底座，也可独立创建各组件 owner；动态配置、持久任务和完整分布式运行时能力仍须分别声明。缓存提供最终一致性；
`hystrix` 的隔离与超时不等于 circuit breaker；`naws_proto.FastFixed` 尚不支持；
普通 Redis 锁的本地序号不能替代远端数据源裁决的 fencing。

配置字段、Redis key、消息字段和既定编码均按各组件协议使用，不能从包名推导或更改。
应用装配、任务调度与关闭边界见 [napp 说明](napp/README.md)。
