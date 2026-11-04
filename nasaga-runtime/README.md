# Saga 接入协议

`nasaga_runtime` 提供 Saga HTTP 出站 HMAC 认证和保留原始业务字节的 Payload 编解码。协调、持久状态和流程推进由 Saga 服务负责；本包当前不发送 HTTP 请求，也不提供参与端或协调服务器。

## HTTP 签名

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

## 原始业务正文

`NewPayload(contentType, schemaID, body, maximum)` 校验并复制业务正文。媒体类型采用小写 kind/subtype，不能带参数，最长 128 字节；schema 使用最多 256 字节的合法 UTF-8，不含首尾空白或控制字符。`application/json` 可以使用空 schema，其它媒体类型必须提供 schema。maximum 是正的业务字节上限，编码展开上界不能溢出。

`Payload` 的 JSON 外壳必须精确包含 `content_type`、`schema_id` 和 `body`。body 按 0..255 的无符号整数数组传输；空二进制正文编码为 `[]`，不使用 Base64 或 null。`DecodePayload` 拒绝根 null、字段缺失、未知/重复字段、大小写别名、null 元素、字符串元素、浮点、`-0` 与越界整数；不能依赖其它 JSON 实现的宽松标量转换。

`DecodePayload(encoded, maximum)` 同时限制解码正文和外层文档，外层最多为 `4 × maximum + 4096` 字节。标准 `json.Unmarshal` 使用 `DefaultPayloadLimit`，即 1 MiB 业务正文上限；失败保留接收者原值。零值 Payload 不可编码为有效协议消息。

JSON 文档必须是严格 UTF-8，字符串不允许孤立 surrogate，数值必须可由有限数值表示，最多 127 层对象或数组。业务 JSON 的空白、字段顺序、大整数文本和重复键原样保留；协议外壳的字段唯一性不机械扩展为任意业务 JSON 的新规则。`Body()` 返回副本，默认格式化隐藏正文和 schema。

正文编码正确不表示 schema 已获定义授权，也不代表 request digest 或创建收据已经得到校验。持久消息、流程定义和接入调用还须按各自合同验证身份及成功事实。
