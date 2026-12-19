# 接入与升级

[中文](migration.md) | [English](migration.en.md)

## 固定依赖来源

当前 `go.mod` 声明 `module nasa`。源码接入用宿主 go.mod 的 `replace nasa => <实际检出路径>`，import 仍为 `nasa/<组件>`。根 package nasa 只提供模块说明，没有 Rust 门面式 API 重导出。

版本化 GitHub module 的公开发布需要仓库实际采用可解析 module 路径，并同步内部 import、消费说明和版本约束；在此之前不提供虚构的 `go get` 版本。语言最低版本以 go.mod 为准，修改后以消费应用完整依赖图为准。

## 移交生命周期

先确定每个连接、任务和 listener 的唯一 owner。资源放 Prepare，消费者声明直接依赖并共享 Gate，关闭遵循停止新受理 → 真实排干 → 释放资源。旧全局 Init、包级调度和 Executor 不自动继承实例化 owner 合同。

不要把 Prepare 的 context 留作后台永久 context，也不要将旧 Handle 接到新一代同名资源。回调应等待自己派生的工作，不能在返回后继续使用已经归还的原始 client。

## 配置和能力映射

在 Go 中用构造参数和显式接线选择 RedisJob、Kafka、服务发现、Mapper 与其它能力。迁移时逐项映射 Rust 的 feature、YAML 和宏所装配的来源与资源。Saga 使用外部协调服务。 [组件索引](../README.md) · [受管能力](managed-capabilities.md)

SQL Source 显式绑定数据库，跨来源嵌套拒绝；通用 COMMIT 错误是 Unknown。AfterCommit 是内存通知，需要可靠恢复时额外建立持久意图。

## 持久布局与身份

混合部署前核对 Redis key、Hash field、stream group、分区数、hash、profile、JSON 空值和整数范围。`ProfileJavaV1` 与 `ProfileRustV2` 的 ACK 保护不同，不能混称同一强度。

RedisJob 用 `NewSources` 按 `Qualifier` 绑定明确客户端。切换节点前核对 namespace、分片和桶数、DispatchGroup、PubSubMode、运行参数标记、Worker 合同修订、Schema 和编码。每个节点保持稳定实例身份，每次进程启动使用唯一 `StartupID`。共享线名和同槽布局只证明协议的一部分，涉及 Go `CLEANING`、`CLEANED` 和显式重入时使用同一协调所有者。先排干现有所有者、保留原未决动作，再按当前持久状态切换控制。 [RedisJob 组件指南](../nadis/job/README.md)

Snowflake 不再允许自动补池或归还编号。转换为非复用账本前须停止旧生成器，并证明历史编号、逻辑时间和新 ID 空间不会重叠；删除键或改 incarnation 不构成该证明。见 [完整边界](../nadis/SNOWFLAKE.md)。

分组缓存正 TTL 依赖 Redis 7.4+ 字段过期；不支持时写入失败，不能退化永久字段。nil 字节与 JSON null 不等价。锁身份编码的具体布局以 [分组缓存](../cacheable/GROUPED_CACHE.md) 为准。

## 升级与回退

先验证新资源和协议，再切换新业务准入，最后排干旧 owner。不可逆数据布局变更、已消耗编号、已提交事务和已接受 Saga 意图不能仅凭回退可执行文件撤销。保留原身份、未知结果及查询/恢复路径。

公开 API 与兼容性沿革通过 Git 提交和实际发布版本确定，文档描述当前实现，不把未实现能力作为接入前提。
