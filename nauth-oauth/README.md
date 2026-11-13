# nauth-oauth

`nasa/nauth-oauth`以包名oauth提供有界、不可变的RSA签名公钥集合。宿主先确认JWKS来源，再通过NewKeySet完整校验。
集合不保留原始JWKS、不交付可变rsa.PublicKey指针，后续调用可固定同一份受信材料。

## 公钥集合合同

NewKeySet接收最多1MiB的完整JWKS JSON，keys须为非空数组且最多128项。kid须非空白、最多256个UTF8字节，
不得含Unicode控制字符，按原文精确匹配，不trim、归一化或转换大小写；任意重复kid拒绝整份。
kty必须精确为RSA，可选alg须为RS256、可选use须为sig；若显式存在key_ops，必须精确为仅含verify的数组。
不接收d、p、q、dp、dq、qi或oth私钥参数，即使其值为null也拒绝。

n与e采用规范无填充Base64urlUInt，拒绝换行、填充、非零尾部填充位、空整数及前导零。
RSA模数须为至少2048位的正奇数，上限4096位；公开指数须为3至2147483647的奇数。
RSA签名密钥下限见[RFC 7518](https://www.rfc-editor.org/rfc/rfc7518.html)。
这些结构约束不证明公钥来源可信，也不验证模数的质因数来源。

严格JSON解析覆盖全部已知及未知字段：拒绝重复名称、非法UTF8、孤立UTF16代理项、多份正文及非对象根。
节点上限16384、深度上限32，均包含未知字段；不接受BOM，不解释模板。
语法与编码使用ErrDocumentInvalid，集合或密钥语义使用ErrKeySetInvalid，整体预算使用ErrCapacity。
任何失败都不返回部分集合，也不静默跳过不支持的key。

KeyIDs显式交付排序且独立的kid列表，不授予密钥修改权限；nil或零值集合拒绝。
默认fmt、JSON和结构化日志不展开kid、公钥或来源正文。构造及读取为纯内存操作，没有IO、后台任务、全局安装或资源关闭权。

## 使用边界

当前入口只校验公钥集合结构，不验证token或构建Principal；不能因JWT可解码或kid存在就授予身份。
不提供远程JWKS拉取、metadata发现、last-good轮换、自动刷新、HTTP认证或YAML装配。
公钥来源、信任更新与实际访问令牌验证须由宿主另行控制。
