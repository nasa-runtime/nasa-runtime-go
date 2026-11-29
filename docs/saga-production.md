# Saga 接入与运行边界

Go 的 `nasaga-runtime` 通过签名 HTTP 请求连接 Saga 协调服务，支持原始 Payload、发起、查询、审计、实例管理和同源 Outbox 可靠发起。协调、定时推进和实例持久事务由部署的 Saga 服务承担。

## 架构与身份

业务冻结 workflow、definition version、tenant、saga/request 身份和 Payload 原始字节，再通过固定受信 HTTP 目标发起。签名覆盖实际路径、原文和新 nonce。密钥、tenant 授权和服务端 producer 身份必须按部署协议绑定，不能相信业务正文自报权限。

Client 的 `StartOperation` 保留累计状态。NotSent 只描述本次未发送；一次 Unknown 不因后续拒绝而消失。只有匹配原身份与 digest 的 Committed/Duplicate 收据确认创建；创建确认不表示整个 Saga 完成。Get 快照没有 Start digest，不能自动清除发起未知。

## 部署前提

明确服务端协议和授权角色，启用可信 TLS 或等价受信传输。HTTP client 固定 HTTP/1.1、无连接复用、无自动重试/重定向/环境代理；握手成本与容量由部署方计入。Query token 原样接续，Audit 分页 GET 正文必须被中间代理保留。

客户端总预算覆盖编码、网络和完整响应验证。设置正文、在途、局部期限和响应边界。超限和响应损坏保留 Unknown，不发布部分结果。完整参数及错误类型见 [组件 README](../nasaga-runtime/README.md)。

## 持久恢复

需要保存可靠发起意图时，在同源 MySQL 或 PostgreSQL 业务事务内调用 `EnqueueStart`，让已冻结的正文和业务数据同时提交。配置该源的 Dispatcher 和 `NewStartIntentPublisher`，以原事件身份重投，收到匹配的 Committed 或 Duplicate 后再确认 Outbox。后续拒绝不抹去先前可能已受理的责任。直接调用 `StartOperation` 时，应用负责保存跨进程的原意图及未知责任。

审计 audit_id 是关联身份，不是唯一事件键；保留页面顺序和服务端 token，不按该字段去重。审计记录不构成管理动作或补偿授权。

参与方可按冻结定义登记逐副本 HTTP 能力。协调服务在受信地址和权限范围内分配路由代次，用已提交的收据确认租期。应用依 `ReadyUntil` 判断该能力当前的本地执行资格，使用同一副本和步骤的原描述续租。

## 停机与观测

先停止新业务发起，再 Close client 等实际调用及解析退出；取消等待不释放未结束容量或删除未知意图。记录状态分类、在途数量和恢复积压，避免暴露 payload、签名材料与 token。服务端数据库、ACL、定义发布和恢复治理按其自身产品合同管理。
