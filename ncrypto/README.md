# ncrypto

提供 AES、RSA、Ed25519、HMAC、哈希、KDF、随机值与编码工具。导入 `nasa/ncrypto`，密钥由宿主注入；本包没有密钥目录、轮换 owner 或配置加载器。

## AES 与编码合同

`EncryptAESGCM`/`DecryptAESGCM` 使用随机 12 字节 nonce，密文为 Base64(nonce ‖ ciphertext ‖ 16 字节 tag)。当前接口没有 AAD 参数。AES key 字符串直接作为原始字节，必须为 16、24 或 32 字节，不自动 Base64/hex 解码。

`GenerateAESKey(bits)` 返回 Base64，因此使用前应按预期解码；不能将编码字符串直接当成原始 key。`GenerateAESKeyHex()` 返回 32 个 ASCII 字符，直接传入 AES 时是 32 字节 key，而不是原始的 16 字节值。跨语言接入必须同时固定编码与字节长度。

## 密钥、签名与口令

`GenerateEd25519KeyPair`、`SignEd25519`、`VerifyEd25519` 提供签名；RSA 有 OAEP、公钥验签及兼容入口。`HMACSHA256Verify`/`HMACSHA512Verify` 用于对应摘要验证。`Bcrypt`/`BcryptCheck` 处理口令哈希，`PBKDF2` 显式指定迭代数与输出位数。

RSA/Ed25519 密钥采用 Base64 编码的公钥 SPKI、私钥 PKCS8。SHA256 默认大写 hex，HMAC 与 PBKDF2 的对应 hex 入口使用小写；不同编码入口不能混用。RSA 兼容分段与 OAEP 入口的消息长度规则不同，不能把分段格式当作标准单块密文。

限制随机输出长度、KDF 工作量和输入正文，避免不可信参数触发无限资源消耗。错误与 false 验证结果必须阻止受保护业务继续执行；不能向不受信任方暴露内部解密细节。

## 兼容密码边界

`EncryptAES` 使用兼容 ECB；CBC 便捷入口保留其兼容 IV 约定；RSA PKCS#1 v1.5 和私钥 type-1 运算仍可直接调用。它们不是现代认证加密协议，私钥运算也不是对外保密。`RSAAESSeal/Open` 属于既有互通格式。

Go 当前没有 Rust 的 NC1/NC2 自描述令牌、Argon2id 现代口令加密入口或相同的 feature/运行期开关隔离。不要从组件名推导这些能力，也不要把同名算法视为字节布局相同。需要认证上下文绑定时，应选择具备明确 AAD/身份合同的方案。

## 资源与观测

纯同步工具，无后台关闭流程。密钥不写入日志、错误标签或源码；宿主负责存储权限、轮换和撤销。解密输出需要符合本包的 UTF-8 字符串合同，任意二进制协议不能直接套用字符串接口。

[安全策略](../SECURITY.md) · [接入与升级](../docs/migration.md)
