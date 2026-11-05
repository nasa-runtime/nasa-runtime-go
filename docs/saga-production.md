# Saga 接入与运行边界

Go 的 `nasaga-runtime` 是 HTTP 签名、Payload、Start/Get/Query/Audit client。它连接已有协调服务，不在本进程运行 Orchestrator、Participant、timer、SQL Store、Inbox 或 Outbox。

## 架构与身份

业务冻结 workflow、definition version、tenant、saga/request 身份和 Payload 原始字节，再通过固定受信 HTTP 目标发起。签名覆盖实际路径、原文和新 nonce。密钥、tenant 授权和服务端 producer 身份必须按部署协议绑定，不能相信业务正文自报权限。

Client 的 `StartOperation` 保留累计状态。NotSent 只描述本次未发送；一次 Unknown 不因后续拒绝而消失。只有匹配原身份与 digest 的 Committed/Duplicate 收据确认创建；创建确认不表示整个 Saga 完成。Get 快照没有 Start digest，不能自动清除发起未知。

## 部署前提

明确服务端协议和授权角色，启用可信 TLS 或等价受信传输。HTTP client 固定 HTTP/1.1、无连接复用、无自动重试/重定向/环境代理；握手成本与容量由部署方计入。Query token 原样接续，Audit 分页 GET 正文必须被中间代理保留。

客户端总预算覆盖编码、网络和完整响应验证。设置正文、在途、局部期限和响应边界。超限和响应损坏保留 Unknown，不发布部分结果。完整参数及错误类型见 [组件 README](../nasaga-runtime/README.md)。

## 持久恢复

内存 StartOperation 不跨进程恢复。业务需将原始意图及未知责任持久保存；当前 Go 不提供与业务事务同库的可靠 starter adapter。不能在原意图未知时换新身份再次启动，也不能把查询不到记录直接当作未提交证明。

审计 audit_id 是关联身份，不是唯一事件键；保留页面顺序和服务端 token，不按该字段去重。审计记录不构成管理动作或补偿授权。

## 停机与观测

先停止新业务发起，再 Close client 等实际调用及解析退出；取消等待不释放未结束容量或删除未知意图。记录状态分类、在途数量和恢复积压，避免暴露 payload、签名材料与 token。服务端数据库、ACL、定义发布和恢复治理按其自身产品合同管理。
