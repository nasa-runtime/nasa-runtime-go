# Saga HTTP 签名

`nasaga_runtime.HTTPSigner` 为 Saga 接入端生成与既定 HTTP 合同一致的 HMAC 认证消息。协调、持久状态和流程推进由 Saga 服务负责；本包当前提供出站签名原语，不发送 HTTP 请求，也不提供参与端或协调服务器。

通过 `NewHTTPSigner` 冻结 Producer、KeyHex 和 MaxBodyBytes。producer 只能包含 ASCII 字母、数字、点、下划线、连字符，长度为 1..128 字节；密钥必须是 64 个小写十六进制字符，解码后作为 32 字节 HMAC key。正文容量必须显式配置为正数。

`Prepare(path, body)` 为每次尝试生成新的 128 位随机 nonce 和当前 Unix 毫秒时间。需要外部尝试编排时可使用 `Sign` 显式提供非负 int64 毫秒时间和独占 nonce；原签名不能跨 HTTP 尝试复用。两种入口都会复制并冻结正文，之后修改输入不会改变认证消息。

签名输入为下列字段的 UTF-8 字节，分隔符是单个 LF，正文末尾不额外添加换行：

```text
nasaga-http-v2\n{producer}\n{actual_path}\n{timestamp_ms}\n{nonce}\n{raw_body}
```

`Headers()` 返回独立的 x-saga-producer、x-saga-timestamp、x-saga-nonce、x-saga-signature；`Body()` 返回冻结正文的副本。必须发送该原始正文，不能重新序列化。path 必须以 `/` 开头，为合法 UTF-8，不含 query、fragment、ASCII 空白或控制字节，最长 4096 字节；不自动 trim、清理或转义。

签名没有覆盖 method、host、query 或 Content-Type。发送方必须另外固定受信 scheme/authority、匹配 method 与路由，并禁止自动重定向。HMAC 不加密正文，跨信任域传输使用 TLS。

接收端仍须校验签名、时钟窗口、producer 权限并原子占用共享 nonce；单次 MAC 相等不能替代重放防护。超时不证明服务端未提交，重新签名时必须保留原业务身份与内容。HTTP 接受或 HMAC 正确也不能替代创建收据中的 request digest 和冻结业务身份校验。

签名器并发安全；密钥不通过公开字段或默认格式化输出。完整 HTTP client、定义 canonical 摘要、持久重试、凭据轮换及参与端能力分别具有独立合同，不能从签名原语推导这些保证。
