# nauth-oauth

`nasa/nauth-oauth`以包名oauth提供有界、不可变的RSA签名公钥集合与RS256访问token校验。
宿主先确认JWKS来源，通过NewKeySet完整校验，再由NewVerifier固定同一份公钥和访问策略。
需要轮换时由NewKeyRegistry原子发布完整材料，NewRegistryVerifier固定策略并跟随原域的成功发布。
需要网络取得材料时，由NewRemoteKeySource拥有固定来源的原生HTTP连接与有界实际调用。
显式NewMetadataClient发现最小发行方投影，仅在原issuer与host合同通过后交付JWKS地址。
需要公钥证据期限时，用NewFreshKeyRegistry绑定原生响应的来源与原取得时刻，在实际验签前后执行门禁。
需要长期取钥时，由KeyRefresher独占固定来源，首拉成功后串行刷新，并先保护验签资格再排干实际任务。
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
默认fmt、JSON和结构化日志不展开kid、公钥或来源正文。公钥集合的构造及读取为纯内存操作，没有IO、后台任务、全局安装或资源关闭权。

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

## 有期公钥信任

NewFreshKeyRegistry(initial, maxAge)接收原RemoteKeySource.Fetch交付的完整FetchedKeys，固定其原私有来源，初始代次1。
maxAge须为正且最多365天，严格从完整正文原取得时刻计算，构造、解析、Close、日志和交付延迟都不会续长期限。
缺失、未来或已过期证据拒绝；普通KeySet、外部time.Time或JSON不能构造取钥证据。
此登记域不拥有原HTTP来源，不创建定时器、刷新循环、日志或IO，也不取得其关闭权。

Rotate(candidate)只接受同一原来源更晚且仍新鲜的完整FetchedKeys。即使URL相同，新RemoteKeySource的响应也不能替换原来源；
同一响应重放或逆序交付拒绝。成功将公钥、递增代次、原取得时刻和期限作为一个不可变帧发布，
即使公钥内容相同，也必须有新的实际响应证据。无效、异源、陈旧、重放、停止或代次耗尽保留原帧，
失败不会清空last-good、刷新时间或消耗代次；已经陈旧的域可由原来源新的有效证据恢复。

registry.Verifier(policy)固定该有期域和原token策略，每次VerifyAccessToken在入口取得一份当前完整帧，
使用其原公钥与代次，签名及claims通过后、交付主体之前再次核对原帧期限和当前停止门禁。
新鲜度使用组件真实单调time.Now，期限相等已失效；传给VerifyAccessToken的now只控制token业务时间，不能延长公钥资格。
期间的新轮换不能用新取得时刻为旧材料验签续期，也不能改写该结果的Provenance.KeyGeneration。
失效时不回退构造时旧钥，不按未知kid请求网络；Validate也会拒绝当前陈旧或已停止的有期域。

StopAdmission以纯内存操作永久停止该域的新验证和轮换，不推进代次、不自动关闭原HTTP来源。
外层owner应先停止此信任门禁，再停止来源准入并承担其Wait排干。已进入的验证在主体交付前复验停止，
已交付VerifiedToken仍是先前时刻的事实，业务副作用须继续遵守自己的准入或权威规则。
Snapshot只返回同帧SourceOwnerID、Generation、ObservedAt、ExpiresAt、Fresh和Stopped；Fresh同时要求证据未过期且未停止。
快照是观察，不是未来准入授权，不交付静态公钥或可变来源句柄；默认fmt、JSON及slog保持域状态私有。

通过FetchedKeys.KeySet另行创建的静态校验器，以及普通KeyRegistry的旧视图，仍遵循其原合同，
不会被此有期域停止或到期撤回。需要该门禁的真实请求必须使用registry.Verifier生成的原校验器，
不能只将陈旧状态写入readiness，也不能把独立静态计划当作受管理的验证路径。
ErrFreshKeysStale、ErrFreshKeysStopped、ErrKeySourceMismatch和ErrKeyReceiptNotNewer分别表示期限、停止、异源和非更新证据拒绝。

## 独占串行刷新

NewKeyRefresher(options)只构造固定来源和刷新声明，不联网。DefaultKeyRefresherOptions提供默认远程来源预算、
30秒RefreshInterval和1小时MaxAge，Source.URI仍须明确填写。interval须为正，MaxAge须大于interval，
两者均最多365天；Source.MaxInFlight必须为1。来源URL、限额、显式CA池与上述原生传输规则相同，
不接受外部fetch回调、RoundTripper、共享客户端或可替换来源。owner拥有该来源关闭权，对外不交付来源或可变登记域。

Start(ctx)只允许一次实际首拉，以调用方与来源较早期限覆盖首拉及启动观测，取消桥接同时响应原owner停止。
仅完整、仍新鲜的原响应及启动观测全部通过后，才发布有期域并启动唯一循环；此前Verifier返回ErrKeyRefresherNotReady。
首拉失败永久停止该owner并启动资源回收，不能用重复Start重试或重新绑定。普通失败由Start返回固定类别，
Wait仍承担清理结局；启动异常则保留ErrKeyRefresherAborted。构造成功后的所有退出分支均须承担Wait或Close。

```go
options := oauth.DefaultKeyRefresherOptions()
options.Source.URI = "https://issuer.example/keys"
options.Source.AllowedHosts = []string{"issuer.example"}
owner, err := oauth.NewKeyRefresher(options)
if err != nil {
    return err
}
defer owner.Close(shutdownCtx)
if err := owner.Start(startupCtx); err != nil {
    return err
}
verifier, err := owner.Verifier(policy)
```

shutdownCtx须为宿主独立关闭预算，实际使用中应观察Close错误。policy固定token的发行方、受众及算法，
不从远端公钥推导主体或发行方资格。Verifier始终绑定原有期域，随后owner公开句柄或输入配置重赋不能切换该校验器。
通过naweb Bearer或其它入口使用它时，每次真实验签仍执行原新鲜度与永久停止门禁。

循环在上次实际请求及同步刷新观测退出后等待RefreshInterval，再执行一次原生GET；没有重叠、队列或即时重试。
新完整响应经同源、更晚取得证据和当前期限检查后，才一次发布公钥、代次与原期限。
下载、结构或候选失败保留last-good及其原取得时刻；超过期限后实际验签拒绝，后续原来源新响应仍可恢复。
未知kid不会触发取钥。循环不重新发现metadata，不根据响应、token或配置回调更换来源。

StopAdmission只做纯内存保护与取消通知：先永久停止原有期域的新验证和轮换，再停止来源受理，通知实际任务退出。
它不执行日志、等待或宣称Closed。Wait/Close另行承担初始关闭观测，等待真实首拉、循环、原生TLS/Read/Close、
取消桥接及全部同步终态日志退出，最终完成原来源清理和唯一关闭观测。
独立等待预算耗尽时仍保留实际责任，可再次等待；实际日志或证书约束未退出时不会释放责任或关闭Done。
关键任务panic、Goexit或私有来源永久失去关闭证明时，先撤销验证资格再启动清理，保留固定错误，不能无限尝试自恢复。

Done是原稳定只读完成通道，晚于全部实际任务、来源和关闭观测；外层监督器应先等Done，再读取Err。
Err在尚未完成时为nil不代表已退出；终态错误在重复Wait/Err中保持，不记录原panic、网络错误、URL或密钥。
Snapshot包含Starting、Running、Stopping、Closed、CloseFailed、SuccessfulReceipts、FailedReceipts及独立Freshness、Source快照。
成功计数包含首份资格；失败计数包含失败首拉和后续失败，计数饱和不回绕。各部分不承诺同一全局原子时刻，
Running仅表示循环仍开放，不代表当前证据仍新鲜；实际准入使用原校验器，不能依赖该观察。
常态初始化、发布、恢复和排干记录INFO，有限失败WARN，关闭或关键任务终态异常ERROR，日志不展开来源或材料。

## 访问token校验

NewVerifier(keys, policy)固定原KeySet私有状态以及TokenPolicy的ExpectedIssuer、ExpectedAudience、AllowedAlgorithms和LeewaySeconds。
每次构造同时取得独立的验证停止域。Verifier.StopAdmission以无IO操作永久停止原校验器副本的新验证及交付；
Validate与实际验签入口、完成处都复验该域，已完成验签的VerifiedToken在CheckRequestBinding中也复验原停止事实。
该操作不等待已经执行的密码学，不关闭或停止借用的KeyRegistry、FreshKeyRegistry及HTTP来源，宿主仍须保留真实执行责任。
另行构造的校验器有独立停止域；同一公开句柄的值副本继续共享原停止事实，不能通过重赋句柄重新开放。
历史Principal、Times与Provenance读取不被改写；需要交给后续业务的事实仍须遵守原交付复验与业务准入。
WithStopSignal(stopped)还可把校验器绑定宿主固定的只关闭停止通知，返回原公钥与策略的绑定句柄。
nil、已经关闭或重复绑定拒绝；绑定后不能替换通知。不启动等待任务，也不执行宿主回调。
实际验证和CheckRequestBinding直接复验该通知，即使宿主关闭日志阻塞、组件停止回调尚未执行，也不能继续交付。
通知一旦被观察即永久停止原共享域；错误发送通知值同样只会永久关闭，不会产生临时拒绝后重新开放。
ValidateTokenPolicy可在装配取得公钥之前纯预检该策略，不创建主体、执行密码学、读取时钟或输出日志。
issuer须非空白且最多2048个UTF8字节，audience须非空白且最多1024个UTF8字节；均按原文匹配，不trim或归一化。
AllowedAlgorithms必须精确为单项RS256，不接受空白名单、重复项或声明其它能力。零秒容差为严格窗口，时间加法饱和而不回绕。
宿主按真实时钟误差选择固定容差，静态与普通登记域校验使用显式业务now，不执行时钟回调。
有期信任域额外以自身真实单调时钟核对公钥证据，该期限不使用token容差。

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

跨层provider交付可用CheckRequestBinding(token, verifiedAt)核对验证事实是否对应本次原输入及原验证时刻。
verifiedAt须为调用provider前取得、保留单调信息的原time.Now值，且必须就是传给VerifyAccessToken的业务now。
结果只额外保留私有SHA256摘要与原时刻，不输出摘要或原token；另一输入、另一时刻、缺失绑定或丢失单调信息均拒绝。
该时刻不是全局唯一请求编号、外部fencing令牌或独立防重放存储，调用者应为每次认证重新取得自己的原时刻。

摘要及原时刻匹配后，组件读取真实交付时刻，用原业务时钟加单调经过时间复验exp及原容差等时间约束；
provider阻塞、摘要计算或墙钟回退不能续期，期限相等仍已失效。原有期公钥会额外复验当前停止及该事实使用的原取得期限，
后来新公钥证据不能为旧事实续长。此检查不重新验签、不解析claims、不执行网络，不代替选择可信provider与原访问策略。
错误沿ErrTokenRequestBinding、原时间类别或原有期类别返回；失败不改变Principal、Times和Provenance的历史读取语义。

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
池目录Clone也不承诺深复制已有证书对象；宿主须保持证书及约束依赖的信任配置不变，不能并发改写。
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
NativeCloseFailed单独表示原生socket的实际Close结果未知，区别于已经退出的日志或任务异常；它与CloseFailed在同次观察中一致读取。
无法证明原生连接关闭成功时永久停止新拉取，后续等待保留ErrRemoteSourceClose，不以重复Close覆盖失败。
显式CA约束在私有拨号/TLS栈中panic或Goexit时，原请求以固定ErrRemoteFetchAborted失败，实际socket关闭和栈退出仍计入责任。
该来源永久停止准入，不交付本次及仍在执行的其它调用候选，重复Wait保留原异常；不会输出原panic材料。

## 显式metadata发现

NewMetadataClient(expectedIssuer, metadataURI, options)固定发行方原文和完整发现URL，不从token、请求头或未验证文档推导来源。
expectedIssuer须为非空白UTF8文本，最多2048字节，按原文精确比较，不trim；发现入口不额外要求其符合issuer URL语法。
metadataURI使用与固定远程JWKS相同的URL、host、TLS及实际loopback拨号门禁，不自动构造.well-known地址。
这是[RFC 8414](https://www.rfc-editor.org/rfc/rfc8414.html)元数据的有界最小投影，不声称校验规范中的全部发行方或元数据字段。

DefaultMetadataOptions提供3秒、256KiB、1个实际并发和空AllowedHosts；Timeout上限365天、正文上限8MiB、
MaxInFlight上限16，均须为正。RootCAs、host列表、HTTP/1独立连接、拒绝代理/重定向/压缩、
响应头及实际责任域规则与远程JWKS相同；每个客户端有自己的限额与owner身份，不与其它来源共用关闭权。

Fetch(ctx)一次取得完整JSON，要求issuer与jwks_uri为字符串。issuer必须等于原expectedIssuer；
jwks_uri须完整通过原URL与AllowedHosts合同。空名单时还要求其规范host与原metadataURI相同，端口不必相同；
非空名单同时约束原发现URL与返回地址，可明确允许跨host。允许的本机HTTP例外继续适用，不额外承诺scheme或端口相同。
不会因发现文档来自受信地址，就接受userinfo、fragment、非本机HTTP或未允许的新host。
全部已知与未知字段继续受完整字节、严格JSON编码、重复名称、节点和深度门禁约束，任何失败不交付部分投影。

token_endpoint可缺失或null，存在时须为最多4096个UTF8字节的字符串。该字段仅作为有界原文返回，
不验证其URL或授予调用资格；客户端从不调用它，也不自动获取返回的jwks_uri、不轮换注册表或创建认证器。
FetchedMetadata.Metadata显式交付独立AuthorizationServerMetadata值，Issuer、JWKSURI保留原文，TokenEndpoint为独立可选副本。
ObservedAt保留完整正文取得时的单调时刻，不因校验、Close或日志延后续长。默认fmt、JSON与slog保持投影私有，
零值或普通JSON不能构造可信结果；显式读取投影后的存储、日志与后续取钥仍由宿主负责。

StopAdmission、Wait、Close和Snapshot沿用原网络责任域合同，等待预算不能替代真实读取、TLS、Close及日志退出。
Snapshot使用RemoteKeySourceSnapshot作为共有网络账目类型；它不是发现结果仍新鲜、JWKS已取得或业务准入允许的证明。
发现相关日志使用固定metadata操作类别，保留显式任务context，不输出发行方、地址、正文或底层错误。
结构语义、发行方不符和JWKS地址拒绝分别使用ErrMetadataDocumentInvalid、ErrMetadataIssuerMismatch、ErrMetadataJWKSURIInvalid；
严格JSON与容量沿用ErrDocumentInvalid、ErrCapacity，网络、预算、准入及关闭沿用远程来源的固定错误类别。

## 失败与部署边界

失败只使用固定错误类别，不保存token、alg原文、claims或密码学底层错误；多项同时失败时不保证优先级。
公钥、注册表与token校验核心均无IO、全局认证安装或关闭权；远程来源和发现客户端各自拥有其HTTP资源。
周期刷新须显式创建并启动KeyRefresher，或由[napp.NewOAuthComponent](../napp/README.md)接管首拉、原应用Gate、就绪与实际排干。
ValidateKeyRefresherOptions可纯预检完整来源及刷新合同，不创建客户端、复制CA池、执行日志或启动任务。
当前不提供metadata到刷新来源选择、Bearer资源接线或YAML自动装配，远程来源和发现客户端也不自动安装认证。
显式HTTP Bearer接线见[naweb](../naweb/README.md)，共享应用准入与排干见[napp](../napp/README.md)。
公钥来源、信任更新和上游可信时钟仍由宿主控制；token通过不代替路由scope或对象owner授权。
