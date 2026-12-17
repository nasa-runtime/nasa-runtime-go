# ncrypto

提供 NC2 Argon2id/AES-256-GCM 认证加密及只读 NC1 兼容，也提供 AES、RSA、Ed25519、HMAC、哈希、KDF、随机值与编码工具。导入 `nasa/ncrypto`，口令和密钥由宿主注入；本包没有密钥目录、轮换 owner 或配置加载器。

## 现代口令加密

`EncryptModern`/`DecryptModern` 处理 UTF-8 文本，`EncryptModernBytes`/`DecryptModernBytes` 保留任意二进制字节。对应的 `WithAAD` 入口绑定租户、记录或协议上下文：外部 AAD 不写入 token，解密时必须逐字节一致。所有新密文只写 NC2；NC1 仅支持读取，不提供写入、自动重写或弱算法回退。

NC2 使用 Argon2id（协议版本 0x13，内存 65536 KiB、3 轮、并行度 4）派生 32 字节 key，再执行 AES-256-GCM。每次加密从 `crypto/rand.Reader` 完整获取独立的 16 字节 salt 和 12 字节 nonce；宿主必须保持进程安全随机源的安全性及稳定性，熵失败不会生成 token。NC1 使用 token 中有界的 PBKDF2-HMAC-SHA256 迭代数派生 key，只允许空外部 AAD。

```go
token, err := ncrypto.EncryptModernWithAAD("业务正文", password, []byte("tenant/record"))
if err != nil {
    return err
}
plaintext, err := ncrypto.DecryptModernWithAAD(token, password, []byte("tenant/record"))
if err != nil {
    return err
}
_ = plaintext
```

口令必须为 1–1024 字节 UTF-8，不做 trim 或 Unicode 归一化。正文上限 16 MiB、外部 AAD 上限 64 KiB、完整 token 上限 24 MiB。解密先校验完整结构、编码、成本和上下文能力，再执行 KDF；错误口令、篡改认证字段或错误 AAD 不交付任何部分明文。文本入口还验证 UTF-8，字节入口没有文本限制。现代入口的错误为固定类别，不包含原 token、口令、AAD、明文或外部错误正文。

## Web 协议认证加密

`DeriveWebAEADKey` 从 32 字节高熵主密钥以 HKDF-SHA256 派生独立的 `request` 和 `response` 密钥。租户或服务域、路由密钥域、`kid` 和固定算法 `A256GCM` 都随方向按 UTF-8 字节长度分隔后绑定。租户和密钥域取自已认证身份和路由配置。

`EncryptWebAEAD` 返回原始密文及尾部 16 字节标签。`DecryptWebAEAD` 使用原 12 字节 nonce 和逐字节一致的 AAD，仅在认证成功后返回明文。调用方管理密钥选择、同一方向密钥下的 nonce 唯一性、重放占位、报文和并发配额，并在使用完毕后释放或清理密钥材料。

## AES 与编码合同

`EncryptAESGCM`/`DecryptAESGCM` 使用随机 12 字节 nonce，密文为 Base64(nonce ‖ ciphertext ‖ 16 字节 tag)。当前接口没有 AAD 参数。AES key 字符串直接作为原始字节，必须为 16、24 或 32 字节，不自动 Base64/hex 解码。

`GenerateAESKey(bits)` 返回 Base64，因此使用前应按预期解码；不能将编码字符串直接当成原始 key。`GenerateAESKeyHex()` 返回 32 个 ASCII 字符，直接传入 AES 时是 32 字节 key，而不是原始的 16 字节值。跨语言接入必须同时固定编码与字节长度。

## 密钥、签名与口令

`GenerateEd25519KeyPair`、`SignEd25519`、`VerifyEd25519` 提供签名；RSA 有 OAEP、公钥验签及兼容入口。`HMACSHA256Verify`/`HMACSHA512Verify` 用于对应摘要验证。`Bcrypt`/`BcryptCheck` 处理口令哈希，`PBKDF2` 显式指定迭代数与输出位数。

RSA/Ed25519 密钥采用 Base64 编码的公钥 SPKI、私钥 PKCS8。SHA256 默认大写 hex，HMAC 与 PBKDF2 的对应 hex 入口使用小写；不同编码入口不能混用。RSA 兼容分段与 OAEP 入口的消息长度规则不同，不能把分段格式当作标准单块密文。

限制随机输出长度、KDF 工作量和输入正文，避免不可信参数触发无限资源消耗。错误与 false 验证结果必须阻止受保护业务继续执行；不能向不受信任方暴露内部解密细节。

## 自描述密文结构预检

`ParseModernToken` 完整检查 `NC2.m_cost.t_cost.p_cost.salt.nonce.ciphertext` 或只读兼容格式 `NC1.iterations.salt.nonce.ciphertext`，不执行 KDF、AES 或口令验证。返回的 `ModernEnvelope` 和 `Info()` 仅代表未认证的结构、成本与规模，不能据此接纳请求或信任来源；解密入口仍会执行完整认证。

NC2 接受 Argon2id 内存 65536–131072 KiB、轮数 3–6、并行度 1–8；`DefaultModernParameters()` 为 65536/3/4。NC1 迭代数为 100000–10000000。参数按原协议解析十进制 u32，允许前导加号及零；规范化后的数值参与 AAD，不使用原十进制文本。salt 为 16 字节、nonce 为 12 字节，均为严格无填充 Base64url；密文包含至少 16 字节 tag，最大为 16 MiB + 16 字节。完整 token 上限 24 MiB，所有门禁在密码学工作前完成。

`AssociatedData(external)` 返回独立认证数据：NC1 为前缀、迭代数大端 u32、salt 和 nonce，且拒绝非空外部上下文；NC2 为前缀、三个成本大端 u32、salt、nonce、外部长度大端 u64 与原外部字节。外部 AAD 最多 64 KiB，不写入 token；格式预检不提供任何认证成功保证。

## 兼容密码边界

`EncryptAES` 使用兼容 ECB，CBC 便捷入口保留其兼容 IV 约定。`DecryptRSAPrivate`、`EncryptRSAPrivate` 和 `RSAAESSeal` 默认返回 `KindConfig`。受控迁移进程可用 `go build -tags legacy_rsa_private` 启用，继续采用各自的历史编码。私钥 type-1 包装由持有公钥的一方读取。

`ValidateRSAPrivateKey` 读取 PKCS8 私钥格式和模数位数。`LegacyRSAPrivateOperationsEnabled` 用于装配时检查当前构建的实际兼容权限。

默认构建可用 `DecryptRSAPublic` 和 `RSAAESOpen` 读取原有响应，也支持 RSA-OAEP 及签名验签。公钥读取沿用历史编码并验证原填充及 UTF-8；业务授权和响应来源校验由宿主负责。新应用载荷使用 NC2 或明确的认证加密协议。

## 资源与观测

纯同步工具，无后台关闭流程或取消后继续计算的包装。一次调用在真实 KDF、AEAD 和本包临时清理完成后返回；单次参数上限不限制进程总并发，宿主必须用执行额度限制同时在途数，并一直持有额度到实际返回。NC2 单次 Argon2 工作区可接近 128 MiB，正文、编码与其它缓冲区另计；多次并发会累加资源需求。

本包清零其持有的派生 key、Argon2 口令副本、临时 AAD、加密明文快照及失败解密输出；文本解密在生成返回字符串后清零临时字节。该措施不保证 Go 运行时、第三方 Argon2 内部工作区、AES 密钥调度、原口令字符串或宿主副本立即擦除，也不保证返回后 OS 内存占用立即下降。成功交付的明文字节由宿主负责使用与清理。

纯密码计算不写日志；宿主在业务边界记录成功与失败类别，禁止记录秘密正文。宿主负责存储权限、口令生命周期、轮换、撤销及业务授权；口令认证和 AAD 绑定不能代替这些责任。

[安全策略](../SECURITY.md) · [接入与升级](../docs/migration.md)

## RS256 公钥交换

`RSAPublicComponents` 从标准 Base64 编码的 SPKI 公钥导出无前导零的无符号大端模数和指数。发布前用 `ValidateRS256PublicComponents(n, e)` 确认模数为 2048 至 4096 位，模数和指数均为奇数，指数从 3 到 2³³−1、小于模数且能用本机 int 表示。信任来源与轮换由宿主负责。

`VerifyRS256Components(message, signature, n, e)` 接收原始消息和已解码的签名，沿用 Go 标准库的 RSA 验签限制，不单独要求模数达到 2048 位。验签失败或参数无效返回 false。使用 JWT 时还需独立校验算法、签发者、受众及有效期。
