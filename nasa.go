// Package nasa 提供 nasa-runtime-go 的模块说明；具体能力通过 nasa/<组件名> 按需导入。
//
// 当前 Go module 为 nasa。子包名称与对应 Rust 组件保持一致；日期由 nabase/date 提供，
// 消息协议独立位于 naws-proto，其 Go package 标识符为 naws_proto。
// 本包不创建全局资源，也不转发子包 API。
//
// 现有组件包括应用生命周期 napp、请求期限与真实工作容量 nabudget、缓存 cacheable、事务 natx、幂等 naidempotency、事件队列 naoutbox-core、路由 naweb、静态合同文档 naopenapi、并发隔离与超时 hystrix、
// 本地分区执行 napart、调度 nasched、Redis 及分区消费 nadis、长连接 naws、
// 协议 naws-proto、日志 nalog、数值 nanum、密码工具 ncrypto、基础响应与日期 nabase、
// 图片 naimg 和文件存储 naobject。
//
// nadis/job 提供普通与 Fanout 持久任务。节点以登记、心跳、当前分派和租约控制执行权，
// 使用 Redis 持久索引接续丢失的通知。宿主负责来源、定义、节点生命周期和未决操作核对。
//
// 调用方应显式传递 context.Context，并管理连接、任务与关闭句柄的生命周期。
// hystrix 提供并发隔离和超时，不提供circuit breaker；naws_proto.FixedPlan支持定宽primitive，内置引用结构仍拒绝FastFixed。
// 缓存采用最终一致性，不承担事务幂等责任。
//
// Java、Rust 与 Go 共享身份、线协议与持久状态合同。组件名称一致不代表能力全部等价；
// 跨语言部署仍须遵守各组件实际支持的协议与兼容配置。
package nasa
