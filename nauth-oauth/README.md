# nauth-oauth

`nasa/nauth-oauth`以包名oauth提供有界、不可变的RSA签名公钥集合与RS256访问token校验。
宿主先确认JWKS来源，通过NewKeySet完整校验，再由NewVerifier固定同一份公钥和访问策略。
需要轮换时由NewKeyRegistry原子发布完整材料，NewRegistryVerifier固定策略并跟随原域的成功发布。
需要网络取得材料时，由NewRemoteKeySource拥有固定来源的原生HTTP连接与有界实际调用。
只有原JWT签名、token类型、issuer、audience及时间策略全部通过，才交付可供授权层使用的Principal。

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

## 原子公钥轮换

NewKeyRegistry(initial)接收原完整受检集合，初始代次为1；Rotate(candidate)只接收已经完整构造成功的KeySet。
成功时将公钥集合与新代次作为一个不可变帧原子发布；nil或零值候选、失效登记域及代次耗尽都保留last-good，不消耗代次。
每次成功Rotate都会推进代次，即使候选内容相同；达到uint64最大值后拒绝继续发布，不回绕。
公钥来源可信性由调用方确认，结构通过不能自动取得轮换资格。

Snapshot一次固定当前完整帧。KeySnapshot.Generation只读原代次，KeySet交付原集合的独立只读句柄；
后续轮换、输入或返回公开句柄重赋不会改变该视图。Snapshot.Verifier(policy)创建绑定原帧的静态校验器，
它继续信任该快照原钥；直接NewVerifier(keys, policy)同样是静态计划，Provenance.KeyGeneration为0。

需要每次验证跟随轮换时使用NewRegistryVerifier(registry, policy)。该入口固定原登记域和策略，
每次VerifyAccessToken开始只取得一个当前完整帧，选钥、验签与Provenance.KeyGeneration始终对应同代材料。
验证进行中的轮换不会改绑该调用，失效当前帧不会回退到构造时旧钥，同名新登记域不能替换原句柄。

原登记快照、静态校验器和已经形成的VerifiedToken不会被轮换撤回。需要停止信任旧钥时，
宿主应让后续请求使用原登记域的动态校验器，并控制旧静态计划的使用；代次不代替下游业务授权或跨请求持续资格。
本登记域只有进程内发布，没有持久化、共识、后台刷新、关闭权或外部fencing。

## 访问token校验

NewVerifier(keys, policy)固定原KeySet私有状态以及TokenPolicy的ExpectedIssuer、ExpectedAudience、AllowedAlgorithms和LeewaySeconds。
issuer须非空白且最多2048个UTF8字节，audience须非空白且最多1024个UTF8字节；均按原文匹配，不trim或归一化。
AllowedAlgorithms必须精确为单项RS256，不接受空白名单、重复项或声明其它能力。零秒容差为严格窗口，时间加法饱和而不回绕。
宿主按真实时钟误差选择固定容差，校验不读取全局时间或执行时钟回调。

VerifyAccessToken(token, now)只接受完整三段无填充Base64url JWT。总文本最多96KiB，解码后header最多4096字节、
claims最多64KiB、签名最多512字节；段分配前先限额，全部JSON字段继续遵守节点、深度、编码和重复名称门禁。
从原固定集合按精确kid选钥，不使用token中的jku、jwk或证书提示扩大信任来源，也不发送网络请求。
签名输入为原前两段字节及原点号，执行RSA PKCS1v1.5/SHA256验证，不通过重编码JSON替代原文。
不支持crit、b64或zip扩展，只要声明就拒绝，避免未知关键语义、未编码payload或压缩进入普通JWT路径。

签名通过后要求typ忽略大小写等于简写at+jwt，issuer精确匹配，aud为匹配单串或包含预期值的完整字符串数组。
数组最多128项且每项最多1024个UTF8字节，不能忽略错误元素。exp必需，now须严格小于exp与容差的饱和和；
可选nbf、iat不能大于now与容差的饱和和。时间声明只接收uint64十进制整数，不接受负数、浮点、指数或舍入，null按缺失处理。
now按epoch秒比较，epoch之前按零秒；不把uint64时间转换成可能溢出的time.Duration。

sub、client_id、tenant及scope可选；tenant兼容tenant_id和tid，但两个别名同时出现即拒绝，即使值相同或null。
scope按Unicode空白分割，交由[naauthz](../naauthz/README.md)完整主体预算校验，不补身份或缺失scope。
当前要求上述验证子集，不额外强制iat、sub、client_id或jti存在，也不声称覆盖[RFC 9068](https://www.rfc-editor.org/rfc/rfc9068.html)的全部必需声明。
业务若要求固定主体或租户，须在已验证Principal上继续核对该合同。

VerifiedToken.Principal、Times与Provenance显式交付原主体、整数时间及发行方/受众/实际kid的独立副本；
返回句柄重赋或数组修改不会改写原已验证事实。零值token不能取得可信Principal，普通JSON不能构造其私有信任状态。
结果不保留原token、签名或未知claims，不提供未验签claims入口；时间快照不重新核对当前时刻，也不授予跨请求持续权限。

## 固定远程JWKS来源

```go
options := oauth.DefaultRemoteKeySourceOptions()
options.URI = "https://issuer.example/keys"
options.AllowedHosts = []string{"issuer.example"}
source, err := oauth.NewRemoteKeySource(options)
if err != nil {
    return err
}
defer source.Close(shutdownCtx)
fetched, err := source.Fetch(ctx)
if err != nil {
    return err
}
keys, err := fetched.KeySet()
```

例中的shutdownCtx由宿主提供独立关闭预算，所有退出分支均须承担Close责任并观察关闭错误；不能复用已取消的请求预算声称排干。
构造只冻结配置，不访问网络。URI最多4096个UTF8字节，须为有host的绝对HTTPS URL，无userinfo或fragment；
HTTP仅允许精确localhost、127.0.0.1和::1，并在实际连接前复验解析结果为loopback IP。
host使用ASCII DNS标签或规范IP，不隐式执行IDNA，不接受尾点、zone、通配或host内端口。
AllowedHosts为空时仅使用原固定URL；非空时须精确包含其规范host，最多128项且去重前计费，DNS大小写统一为小写。
URL允许查询参数，但拒绝空端口、零端口、超范围端口和不完整URL，不跟随HTTP重定向。
HTTPS执行标准证书及原host验证，最低TLS1.2；不承诺DNS/IP固定、阻止私网HTTPS或校验远端身份之外的业务资格。

DefaultRemoteKeySourceOptions提供3秒、1MiB、128项公钥、1个实际并发；调用方只能收紧正文、公钥和超时上限。
Timeout须为正且最多365天，MaxResponseBytes为1至1MiB，MaxKeys为1至128，MaxInFlight为1至16。
没有排队或重试。每次只发一次无Authorization和Cookie的GET，拒绝非2xx、超额响应头、非identity内容编码、
声明长度或实际正文超额；完整材料继续通过严格JSON与RSA公钥集合门禁。失败不交付部分集合。

来源拥有私有HTTP客户端和Transport：不读取环境代理，不借用全局客户端、Cookie Jar、外部RoundTripper或调用者httptrace。
每次请求独立使用HTTP/1连接并关闭，不复用空闲连接，不自动解压。RootCAs非nil时在构造中Clone；
nil使用平台系统根，不承诺冻结系统信任库。证书池内的约束函数仍是宿主交付的原回调，Clone不复制其闭包可变状态。
日志经nalog只记录固定操作、有限错误分类、owner编号与规模；不展开URL、host、正文、公钥或网络错误。
Fetch日志保留显式任务context；context值不会进入HTTP传输，任务标识不构成来源或访问资格。

FetchedKeys.KeySet交付原完整集合的独立只读句柄，ObservedAt交付完整正文读完时的原time.Now值，包含单调时间信息。
该时刻早于解析、Close及同步日志，不因延后交付重算；它不是远端签发时刻、租约或外部fencing证据。
Fetch不发布KeyRegistry，也不把本次成功当作持续新鲜度授权。宿主若实施新鲜度窗口，应以原取得时刻计算，
并在实际验证或业务准入处拒绝失效证据，不能仅修改观测状态。

StopAdmission只做短内存门禁，不执行IO或取消已受理调用。Wait和Close永久停止准入，并等待实际读取、
正文及socket关闭、已进入的拨号/TLS栈、取消桥接和同步终态日志全部退出，再完成唯一关闭观测。
Fetch使用自身与父context较早期限，父取消会通知原生调用；预算耗尽后即使取得材料也不交付。
超时不是强制终止任意回调的机制：若TLS约束、实际Close或日志仍在执行，Fetch继续承担名额直到真实退出。
Wait有独立观察预算，观察取消不会释放实际名额或发布Closed，可以再次等待；初始与最终关闭日志也计入该责任。
Snapshot交付饱和计数与Pending/Closing/Closed/CloseFailed，不声称标准库全部内部goroutine已退出。
无法证明原生连接关闭成功时永久停止新拉取，后续等待保留ErrRemoteSourceClose，不以重复Close覆盖失败。

## 失败与部署边界

失败只使用固定错误类别，不保存token、alg原文、claims或密码学底层错误；多项同时失败时不保证优先级。
公钥、注册表与token校验核心均无IO、全局认证安装或关闭权；远程来源单独拥有其HTTP资源。
当前不提供metadata发现、自动刷新、新鲜度管理owner或YAML装配，远程来源也不自动安装认证。
显式HTTP Bearer接线见[naweb](../naweb/README.md)，共享应用准入与排干见[napp](../napp/README.md)。
公钥来源、信任更新和上游可信时钟仍由宿主控制；token通过不代替路由scope或对象owner授权。
