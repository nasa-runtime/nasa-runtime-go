# 应用部署指南

## 构建与依赖

当前仓库是库模块，没有根目录服务可执行入口。先按 [快速开始](quickstart.md) 在宿主应用接入，再在应用根目录 `go build -trimpath -o app .`。工具链最低 Go 1.26.4，模块路径和替换规则见 [接入与升级](migration.md)。

固定依赖与构建平台。启用视频取帧时安装 ffmpeg；图片、文件和业务 SQL 所需目录、驱动及模块权限由应用提供。没有统一配置自举或自动 schema migration。

## 配置与网络

凭据通过部署环境或宿主秘密管理注入，不写进 README、镜像参数示例或源码。为 HTTP、Redis、SQL 和 S3 分别设置连接/读写/总调用期限；不要假设 context 会强杀任意驱动调用。

Redis Search/JSON 与正 field TTL 需要真实后端能力和 ACL。Snowflake 账本还要求无隐藏重试、持久化和恢复不回退；普通主从切换不能自动保证这些条件。Redis Cluster 多键操作须满足槽约束。

对外 HTTP 与长连接使用受控 TLS、认证、授权、请求体/帧上限。单队列/单帧容量不能替代连接总数、进程内存和下游容量。

## 启动与接流

先完成依赖探测和组件准备，再开放共享准入。Go 没有内置 `/readyz`、`/livez` 或配置化健康路由，宿主分别实现存活与业务就绪。Ready 应同时反映 Gate 和必要的资源证据，不能用端口可连替代。

部署 RedisJob 时为每个来源确认布局和运行参数，再以 `ProbeCapabilities` 核对实际 Redis 主节点、批量命令及当前 Pub/Sub 模式。Dragonfly 部署同时配置 Lua 的动态同槽键与事务支持。由宿主管理 Redis 客户端，把 `RuntimeNode.Snapshot().Ready` 接入就绪门禁，并在停止后等节点真正排干再关闭连接。 [客户端与后端要求](../nadis/job/README.md#只读命令元数据探测)

反向代理和服务注册必须与准入协调。Route 或 ServerBuilder 的构造不自动接入 napp；外部 listener、连接与后台任务必须声明唯一 owner。

## 信号与停机

宿主处理 SIGINT/SIGTERM：先撤销新业务资格，停止触发与读取，再等待执行、ACK、释放和资源借用，最后关闭连接池和日志。容器宽限期应覆盖应用的正常排干窗口，并保留未完成责任的可观测信息。

Shutdown 超时后可继续等待支持重复等待的 owner；若部署策略强制结束进程，不能宣称所有任务已成功终止或外部效果已回滚。事务未知、消费重投与 Saga 发起结果由持久身份恢复。

## 数据与容量

限制数据库池、Runner 排队+执行、调度注册数、单组缓存字段数、长连接队列和对象暂存。文件上传路径由服务端白名单控制，挂载目录不授予任意路径写入资格。

共享持久数据迁移前固定 key、group、partition count、profile、namespace 和 schema。数据保留窗必须覆盖停机、接管与恢复，裁剪不是业务确认。

[运维](operations.md) · [Saga 接入](saga-production.md) · [安全](../SECURITY.md)
