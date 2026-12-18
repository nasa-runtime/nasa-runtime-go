# Saga 接入协议

`nasaga_runtime` 提供 Saga HTTP 发起、实例查询、审计分页、实例管理和定义目录客户端。可靠发起可以随业务事务保存到同源 MySQL 或 PostgreSQL Outbox，经原身份重投，用匹配的业务收据确认创建。Saga 服务负责协调、实例状态和流程推进。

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

签名器并发安全；密钥不通过公开字段或默认格式化输出。定义 canonical 摘要、持久重试、凭据轮换及参与端能力分别具有独立合同，不能从签名原语推导这些保证。

## 有界 HTTP 传输

`NewHTTPTransport` 固定 BaseURL、Signer、AttemptTimeout、MaxResponseBytes 和 MaxInFlight；后面三项必须为正。BaseURL 仅允许 HTTP/HTTPS origin 加明确的 base path，不接受凭据、query、fragment、路径回退或百分号编码的 base path。可使用 `https://saga.example.com/_nasa/saga`。HTTPS 校验主机名和服务端证书，最低 TLS 1.2；RootCAs 为空时使用系统信任，非空时复制指定证书池。HTTP 明文只适用于受信传输环境。

`Exchange(budget, method, route, body, traceparent)` 支持 GET 和 POST，route 是以 `/` 开头的已编码路径。接收方实际看到的完整 base path 加 route 进入 HMAC。每次调用产生新 nonce，并发送冻结的原文；GET 允许显式携带 audit 等协议正文。query、fragment、路径回退、错误转义和未编码空白会在发送前拒绝。

budget 必须是有效的 `nabudget.RequestBudget`，同一业务调用的重试和查询复用同一预算。本次期限取总剩余期限与 AttemptTimeout 的较早值，签名、连接、TLS、响应头和正文读取共用它。容量不足立即拒绝，不建立应用等待队列；容量直到响应正文关闭后才归还。

传输固定使用 HTTP/1.1，并为每次尝试建立新连接，关闭 keep-alive 和 HTTP/2，避免标准 transport 在连接故障后隐式重放同一签名。这里有每次连接/TLS 握手的成本。客户端不读取环境代理、不跟随重定向、不使用 Cookie jar，也不自动重试。迁移目标或轮换凭据应创建新的受信实例。

响应 header 最多 16 KiB。正文既检查声明长度，也检查实际字节数；不自动解压，只接受未编码或 identity 的正文，避免压缩展开绕过容量。`HTTPResponse` 只表示完整的 2xx 响应，Body/Headers 返回副本，业务仍需检查预期状态码和收据。返回正文的后续保留数量由调用方负责，在途容量不是调用方长期内存配额。

失败返回 `HTTPError`，不保存 URL、认证材料或响应正文。`NotSent` 表示本次在传输前被拒绝；`Rejected` 表示本次已完整收到明确的参数、认证、授权、缺失、冲突、前置条件或配额拒绝；断连、超时、超限、重定向和服务器失败保留 `Unknown`。409 的原因不能仅从状态码区分为签名重放或业务冲突，不能统一自动重试。错误分类仅作用于当前尝试，后一次 Rejected/NotSent 不能清除前一次 Unknown。

`Close(ctx)` 先停止新交换，再等待全部实际在途请求结束。它不取消已准入请求，已有请求继续受其原预算约束；等待超时后仍可再次 Close。`InFlight()` 提供容量、使用量和准入关闭状态。

## 原始业务正文

`NewPayload(contentType, schemaID, body, maximum)` 校验并复制业务正文。媒体类型采用小写 kind/subtype，不能带参数，最长 128 字节；schema 使用最多 256 字节的合法 UTF-8，不含首尾空白或控制字符。`application/json` 可以使用空 schema，其它媒体类型必须提供 schema。maximum 是正的业务字节上限，编码展开上界不能溢出。

`Payload` 的 JSON 外壳必须精确包含 `content_type`、`schema_id` 和 `body`。body 按 0..255 的无符号整数数组传输；空二进制正文编码为 `[]`，不使用 Base64 或 null。`DecodePayload` 拒绝根 null、字段缺失、未知/重复字段、大小写别名、null 元素、字符串元素、浮点、`-0` 与越界整数；不能依赖其它 JSON 实现的宽松标量转换。

`DecodePayload(encoded, maximum)` 同时限制解码正文和外层文档，外层最多为 `4 × maximum + 4096` 字节。标准 `json.Unmarshal` 使用 `DefaultPayloadLimit`，即 1 MiB 业务正文上限；失败保留接收者原值。零值 Payload 不可编码为有效协议消息。

JSON 文档必须是严格 UTF-8，字符串不允许孤立 surrogate，数值必须可由有限数值表示，最多 127 层对象或数组。业务 JSON 的空白、字段顺序、大整数文本和重复键原样保留；协议外壳的字段唯一性不机械扩展为任意业务 JSON 的新规则。`Body()` 返回副本，默认格式化隐藏正文和 schema。

正文编码正确不表示 schema 已获定义授权。持久消息、流程定义和接入调用还须按各自合同验证身份及成功事实。

## 启动意图与创建收据

`NewStartIntent(request, maximum)` 校验并冻结 `POST /instances` 的最终正文。maximum 限制整个 HTTP 正文的字节数。TenantID、SagaID、BusinessKey 为 1..256 字节的 UTF-8 文本，不含首尾空白或控制字符；Workflow 使用 1..128 字节结构名称。TriggerID 使用相同文本约束，上限 190 字节。DefinitionVersion 为非零 uint32；ExpectedDefinitionDigest 可省略，提供时必须是 64 位小写 hex。

DeadlineAtMillis 使用 `Optional[int64]`，`Present: true` 区分有效的 epoch 零值和未配置期限，允许完整 int64 毫秒范围。该期限属于 Saga 实例业务合同，不是单次 HTTP 超时。Traceparent 可省略，提供时必须为合法 W3C v00，trace/span 身份不能全零。

Input 与 Payload 互斥。Input 接受旧 JSON 入口，并在最终 wire 正文中保留原始文本；服务端仍会按 JSON 值解释它，JSON null 表示没有旧输入。需要保持字节身份时使用 Payload，其中 `application/json` 的 `null` 字节正文仍是实际 Payload。只有完整外层文档也满足深度与数值限制，意图才能构造成功。

```go
intent, err := nasaga_runtime.NewStartIntent(nasaga_runtime.StartRequest{
    TenantID:          "tenant-a",
    SagaID:            "order-42",
    Workflow:          "order.create",
    DefinitionVersion: 1,
    BusinessKey:       "order-42",
    TriggerID:         "create-order-42",
    Payload:           &payload,
}, 2 << 20)
```

`Body()` 返回独立副本，`BodySHA256()` 是该正文的完整性摘要。重试必须使用同一意图正文、身份及业务期限，为每次 HTTP 尝试生成新签名。BodySHA256 不等于服务端 `request_digest`；后者还绑定服务端定义、首步和业务语义，客户端不在缺少权威定义信息时自行替代。

取得受信服务的 HTTP 200 后，通过 `intent.VerifyReceipt(body, maximum, expectedRequestDigest)` 确认创建事实。它要求完整的 `status`、`request_digest` 和 `saga`，只接受 `Committed`/`Duplicate`，严格拒绝重复/未知字段、null 身份、缺失顺序字段、浮点整数以及未知状态。返回快照的租户、实例、workflow、业务键、定义版本和业务期限必须匹配冻结请求；请求指定定义摘要时还必须相等。

expectedRequestDigest 只能来自已有的匹配权威证据，首次没有该证据时传空字符串；此时校验服务端摘要的形式及完整收据身份，不声称独立重算了服务端语义摘要。已有摘要时要求严格相等。快照中的 StateVersion/ControlVersion 为 uint64，解析不经 float64；与只支持有符号整数的调用端交换时需另行遵守其可表示范围。

创建收据不等于流程最终成功，后续状态仍由协调服务裁决。损坏或身份错配的成功响应统一返回 `ErrStartReceipt`，不能据此声称远端未提交。先前尝试结果不确定时，后一次拒绝也不能抹去先前的未知事实；调用方需保留原意图，通过匹配收据或权威查询收敛。StartIntent 与收据原语不单独保存尝试状态，需要通过下述 StartOperation 累计调用事实。

## 类型化 Start/Get client

`NewHTTPClient(config)` 接管自己的 HTTPTransport，配置与传输层一致。`client.NewStart(intent, expectedRequestDigest)` 把冻结意图绑定至该 client，返回共享状态的 StartOperation；不会立即发送。已有可信语义摘要时可传入，没有时传空字符串。

`operation.Attempt(budget)` 每次最多发送一次 `POST /instances`，不自动重试；对同一 operation 的并发调用即时返回 `ErrStartBusy`。句柄的值副本仍共享同一状态。只有状态为 200、Content-Type 唯一且为 UTF-8 application/json、创建收据与冻结身份完整匹配时才发布 Confirmed。确认后再次 Attempt 直接返回缓存收据，不重新发送创建请求；收据中的快照仍是确认时事实，需要最新状态时调用 Get。

`operation.Progress()` 在同一锁内返回 State、Attempts、InFlight 与最近一次传输裁决。Attempts 统计取得串行执行资格的 Attempt 调用，包括传输前的本地拒绝，不等于网络请求数。InFlight 为 true 时本次结果尚未发布，不能把先前的 State 当作本次最终结果。

- Unsent：尚无已交给传输的尝试结果，本地预算或配置拒绝不改变该状态。
- Rejected：已完成尝试均未留下未知结果，最近一次远端尝试明确拒绝。
- Unknown：至少一次尝试可能已被远端接受，尚无匹配权威收据。后续 NotSent/Rejected 均不清除此状态。
- Confirmed：已取得与冻结意图匹配的 Committed/Duplicate 收据；它表示创建事实，不表示流程完成。

失败返回 `StartError`，其 State 保存累计意图状态，Attempt 保存单次 HTTPError。可用 `errors.As` 同时读取两层语义，用 `errors.Is` 识别取消、期限或容量哨兵。不要只根据最后一个 HTTP 状态决定原业务未执行。重新构造 operation 会失去既有本地账本，不能用来消除 Unknown；需要跨进程恢复时必须另行持久化原意图及未确认责任。当前不提供持久 Outbox 或自动恢复器。

`client.Get(budget, tenantID, sagaID, traceparent)` 发送空正文 GET，对身份逐路径段转义，并严格核对返回的租户和实例。身份编码后的路径含回退段或反斜杠时会在发送前拒绝。未知状态、缺少顺序字段或返回其它实例均为 `ErrSnapshot`；404 保留 HTTPNotFound。Get 快照没有 start request digest，因此此方法不会自动清除任何 StartOperation 的 Unknown。

类型化 client 的 MaxInFlight 覆盖请求编码、传输及响应完整校验，名额不会在网络读取结束时提前归还。发布成功结果前再次检查调用总预算，过期的响应不作为及时成功发布；同步解析通过正文容量限制控制工作量，不承诺强行中断正在执行的 JSON 解析。client.InFlight() 反映完整调用的责任，client.Close 先关闭调用准入，等全部解析退出后再关闭传输；等待取消不释放实际名额，也不清除未确认意图。管理操作、定义发布和参与端需要各自的授权与协议入口。

## 实例分页查询

`client.Query(budget, request, traceparent)` 通过 `POST /instances/query` 读取一页实例。TenantID 必填，Workflow 可省略；Statuses 只能使用当前实例状态，最多传入 8 项，发送前复制、排序和去重。PageSize 为 0 时使用 100，其它值限于 1..1000。CreatedFromMillis/CreatedToMillis 可分别省略，提供时限制为 `0..32536771199999` 毫秒，下界不能大于上界。

AfterSagaID 仅用于没有时间范围的初始 keyset 查询，不能和 PageToken 并用。有时间范围时使用服务端 PageToken 接续。token 最长 4161 字节，必须是非空且不含首尾空白或控制字符的 UTF-8 原文；客户端不解析或重签 token，服务端仍负责验证其认证和完整过滤范围。后续页保持同一过滤条件和总预算，Query 不会自动遍历或重试。

每页必须包含 `sagas` 数组和可空 `next_page_token`。返回记录数不能超过请求页大小，实例身份不得重复；每条记录都要匹配租户、可选 workflow 和状态集合，并包含创建、更新时间。未知/重复字段、null 数组、损坏快照、重复当前 token 或空页携带继续 token 都会拒绝整页，返回包含 `ErrQueryPage` 的 Unknown 错误。

服务端按微秒执行左闭右开时间过滤，HTTP 时间值为舍入后的毫秒投影。投影等于毫秒上界的记录可能仍在原区间内，客户端只拒绝投影足以证明越界的记录；请求上下界相等时，任何非空页面都不合法。客户端不使用舍入后的毫秒重建微秒游标，也不推测数据库排序规则。

`page.Sagas()` 返回独立记录切片，`page.NextPageToken()` 返回下一页原始 token，空字符串表示末页。默认格式化隐藏记录内容和 token。Query 不构成启动意图的 request digest 证明。

## 审计分页读取

`client.Audit(budget, request, traceparent)` 使用 `GET /instances/{tenant}/{saga}/audit`。未指定页大小与 token 时发送空正文；有分页条件时发送原始 JSON GET 正文，正文参加 HMAC，不转换成 query 参数。中间代理必须保留 GET 正文。服务端要求独立的 audit 权限，read 权限不能替代它。

PageSize 为 0 使用 100，其它值限于 1..1000；token 使用与 Query 相同的容量和原文约束。页面必须有 records 数组和可空 next_page_token，超页、空页携带继续 token 或原 token 循环返回均拒绝整页。所有返回记录必须具有 audit_id、已知 kind、原始 occurred_at 文本、int64 occurred_at_ms 和 details 对象。当前 kind 为 attempt、transition、control、management、conflict；transition/control 必须包含 uint64 state_version，其它类型保留版本缺失与零值的区别。

audit_id 是业务关联身份，不能作为审计事件唯一键。同一 attempt 的开始和终态记录可以具有相同 audit_id，客户端按页面原序完整保留，不按该字段去重。数据库事件序号没有直接暴露在公共记录中，下一页必须使用服务端 token，不能根据身份、毫秒时间或返回条数自建游标。

`record.Metadata()` 返回独立元数据，`record.Details()` 返回原始 JSON 明细副本。审计身份不是通用 UUID，时间文本可能来自不同数据库，客户端不重新解释其格式或推断与毫秒投影之间的精度关系。details 要求顶层字段唯一，内部业务值、大整数和嵌套内容原样保留；本接口不校验各类明细的内部业务 schema，也不把审计事实转换成动作、补偿或恢复授权。

`page.Records()` 返回独立记录切片，默认格式化隐藏原文、管理原因和 token。审计记录自身不携带租户/实例字段，其范围依赖固定受信目标、已编码请求路径和服务端授权；客户端不声称能从单条记录重新证明租户归属。缺失证据或损坏页面返回包含 ErrAuditPage 的 Unknown 错误，不发布部分页面，也不清除任何启动意图的未知状态。

## 实例管理

`client.Administer(budget, action, request, traceparent)` 对原实例提交暂停、恢复、重试补偿、重试处置或人工关闭。服务端根据签名主体核验租户和管理权限，并在同一事务记录操作身份、原因和状态变化。

`AdminRequest.OperationID` 必填且最多 190 字节，`Reason` 最多 512 字节。可按需提供 `ExpectedStateVersion` 和 `ExpectedControlVersion`，显式传入零值仍作为前置条件。两者分别检查业务状态和管理控制的版本。成功返回同一实例的完整快照。

每次调用只发送一次。超时、断线或损坏的成功响应保留未知结果。需要再次确认时沿用原实例、动作、操作身份、原因和前置条件。后来一次明确拒绝只说明该次尝试的结果。

## 同事务可靠发起

`EnqueueStart(ctx, writer, tenant, intent)` 将冻结的 `StartIntent` 追加到业务使用的同源 MySQL 或 PostgreSQL Outbox。`ctx` 携带该数据源的活动事务，`writer` 是其持久 Outbox，`tenant` 使用业务入口认证的租户。意图的租户必须与事务归因一致。稳定事件身份由实际保存的原始 JSON 计算，业务正文和可选链路上下文随同事件保留。

事务正文应把追加错误返回给外层事务。成功追加交付事件 UUID，外层业务事务提交后该事件才成为持久事实。

用 `NewStartIntentPublisher(client)` 把已提交事件接入同一数据源的 Outbox Dispatcher。为 Saga 配置独立通道，或在共享通道中按事件类型转发 `SagaStartIntent` 的 `saga.start.requested`。应用负责运行 Dispatcher 并管理 HTTPClient 的生命周期。每轮只在匹配的 `Committed` 或 `Duplicate` 收据后确认该行。

网络中断、服务端拒绝和未核对的收据均保留有效意图供原身份重投。进程重启后仍使用已存正文和新的传输签名。损坏的持久事件报告确定性合同错误，由 Outbox 的运维处置和死信策略处理。

## 参与方 HTTP 能力登记

`NewHTTPCapability(spec, resultSigner)` 从冻结定义选取一个步骤，声明拥有者、稳定副本身份、HTTP origin 和实际 Saga 基础路径。使用该步骤向协调服务回传结果时的真实签名器派生结果凭据合同。协调服务的地址策略和拥有者授权负责审核该声明。

`client.RegisterCapability(budget, capability, traceparent)` 使用相同步骤拥有者的 Registry 身份登记并续租。成功后使用 `lease.Descriptor()` 携带已确认的路由代次再次登记。应用将 `lease.ReadyUntil()` 作为该能力的执行截止点，收据有效期还受本地已用租期限制。能力租约说明该副本的路由已登记，流程状态仍通过定义目录获取。

同一副本配置多个步骤时，`NewCapabilitySet` 绑定全部能力。同一租户、流程和定义版本必须使用相同定义摘要。应用调用 `Renew` 以同一请求预算完成一轮登记，完整确认后按最早到期时间开放 `Allows`。执行前复验原流程键、定义摘要与步骤。续租失败会撤销准入，成功续租可以恢复。退役时先调用 `StopAdmission`，由 `Wait` 等待已开始的续租结束，再关闭借入的 Registry 客户端。

使用 `napp.ServiceRunner` 的应用可通过 `NewSagaParticipantInitializer` 装配自动续租、动态就绪和停机排干。见 [Saga 参与方续租](../napp/README.md#saga-参与方续租)。

`DecodeParticipantCommand` 对 `execute`、`cancel`、`compensate` 和 `resolve` 的命令原文分别限制外层编码和业务正文字节，复算跨尝试稳定的效果 ID 与单次尝试的命令 ID。原始 `raw_payload` 保留媒体类型、schema 和字节，兼容 `payload` 作为 JSON 读取。两个正文来源同时出现时拒绝该命令。参与方在处理前通过 `VerifyPayloadContract` 与本地步骤合同核对实际正文，发送方认证和本地持久处理也须由入口执行。

命令入口可使用 `NewParticipantHTTPAuthenticator` 固定 `<basePath>/commands`、协调端身份和允许的时钟偏差。把有界的原始正文、实际路径和请求头传给 `Authenticate`，在解析命令前取得已认证发送者。应用先在所有参与副本共用的命名 SQL 来源执行对应 [MySQL](schema/mysql/http_replay.sql) 或 [PostgreSQL](schema/postgresql/http_replay.sql) 迁移，再以 `NewParticipantHTTPReplayStore` 验证账本。来自同一发布者的 nonce 保留到签名时间窗的最后一个有效毫秒，只有独立事务确认首次占用才交付发送者。入口可将凭据不符、重复签名和账本不可用分别映射为 HTTP 401、409 和 503。

`NewParticipantHTTPCommandHandler` 将原字节认证与执行器组合成可挂载的 `http.Handler`。将 `Path()` 按原样挂载并用同一基础路径登记能力，传入应用当前就绪函数及命令正文、业务载荷、并发与请求时限。入口只接收 POST，校验 `x-saga-event-id` 与原命令 ID；只有业务事务确认后才返回 `Committed` 或 `Duplicate`。收到重复签名或临时拒绝时，协调端用同一命令 ID 和新签名重投。停机调用 `Close(ctx)` 关闭准入并等待已受理请求真实退出。使用可传播 HTTP 读期限的监听器及中间件，或在宿主设置有界请求读取期限。

`NewParticipantResult` 用原命令 ID 派生与协调器一致的结果事件 ID，并检查各阶段允许的终态。`ALREADY_TERMINAL` 需要携带实际的正向终态，其余结果不携带该字段。`OutboxEvent` 生成 `saga.result` 事件，沿用原租户和 Saga 聚合身份。`DecodeParticipantResult` 在重投前复验同一事件身份并保留存储原文。业务效果和结果事件应在参与方的同源事务中提交。

`NewParticipantResultPublisher` 将结果 Outbox 绑定到固定协调服务与本参与方结果凭据。它在 `/results` 原样签名并发送持久正文，复用同一个事件 ID，每次尝试使用新的 nonce。`Committed` 和 `Duplicate` 都确认原结果。协议明确拒绝时交给 Outbox 的终止处理，网络中断、临时拒绝和收据不明时保留原事件继续投递。

结果派发使用独立于命令路由租约的恢复资格。命令入口停止并排干后，恢复实例可以连接原业务库，用原参与方的结果凭据启动同源 Outbox Dispatcher，继续交付已经提交的结果。原租户、事件 ID、正文和链路来自持久行，协调服务确认后由 Dispatcher 推进派发状态。

`NewParticipantExecutor` 为正向步骤绑定已冻结的定义、本地处理函数、协调端身份和当前租约。业务来源需要迁移同源 Inbox、Outbox 以及 [MySQL](schema/mysql/participant_step.sql) 或 [PostgreSQL](schema/postgresql/participant_step.sql) 步骤门禁。应用显式准备对应后端的 Inbox 和 Outbox，传入执行器的 `Inbox` 与 `Outbox`；两者的来源代次都须与业务 `natx.Source` 一致。只使用远程客户端的应用可直接导入本包，无须链接数据库驱动。`Execute` 接收入口认证的发送者和复验的命令，使用同一事务去重、锁定步骤、运行同步业务并追加结果。业务函数从传入的事务上下文取得原连接。原命令重复时返回 `ParticipantDeliveryDuplicate`，新的尝试复用持久的正向裁决，同一效果只执行业务一次。事务失败时由原命令重投，已持久化的取消门禁会阻止正向效果。

`CancelLocal` 处理 `local-fenceable` 步骤的取消命令。取消与正向执行锁住同一个步骤。取消先到时，屏障与 `CANCEL_CONFIRMED` 结果一起提交，后到的正向命令只能提交去重记录。已有正向终态时，取消结果携带该终态；原效果仍不确定时返回 `RESOLUTION_PENDING`。同一取消效果重投沿用原裁决。

对 `externally-cancellable` 步骤，在 `ParticipantExecuteBinding.CancelExternal` 配置业务回调，并通过 `CancelExternal` 处理命令。回调使用本次取消的 `EffectID` 去重，使用单独传入的正向效果 ID 选择取消目标。框架保持步骤行锁直至真实裁决、Inbox 和结果一起提交。外部调用或本地提交结果不确定时，同一命令继续以原效果 ID 重投；已提交裁决会直接重放。

对 `compensable` 步骤，在 `ParticipantExecuteBinding.Compensate` 配置补偿业务，通过 `Compensate` 接收命令。框架持有原步骤行锁，复验持久正向成功，再用原事务确认补偿业务与结果。补偿回调用实例和步骤读取要撤销的业务事实，外部撤销以原补偿 `EffectID` 去重。已提交的未知补偿只重放未知裁决。已暂停的补偿须有受信协调端携带的管理恢复操作和原正向成功证据，才可重新执行。

对使用 `poll` 的步骤，在 `ParticipantExecuteBinding.Resolve` 配置查询业务，并通过 `Resolve` 处理命令。回调使用原门禁交付的正向或补偿 `ParticipantResolveTarget.EffectID` 查询；查询命令拥有独立的 `EffectID`。仍未知时保留查询责任，只在协调端发出下一次尝试时继续。已确定正向终态会同时收口旧取消待查，已确定补偿未发生会重新开放补偿准入。


## 签名流程定义

`NewDefinitionArtifact(spec, maximum)` 使用租户、发布主体、流程名称、定义版本和有序步骤构造不可变制品。`maximum` 为规范 JSON 原文的字节上限。所有步骤都声明独立的执行主体、补偿能力、取消方式、执行期限和迟到成功策略。不可补偿的步骤位于末尾。可能产生未知结果的外部步骤同时声明解决方式和总期限。

`Seal()` 是覆盖流程名称、定义版本和有序步骤业务合同的 SHA-256 摘要，包含每步的执行主体与非缺省 Payload 合同。`CanonicalDocument()` 还包含租户和发布主体。`artifact.Sign(keyID, privateKeyBase64)` 使用 Ed25519 PKCS#8 私钥签署该完整原文。返回制品的 JSON 信封包含文档、文档 SHA-256、密钥名和签名。同一制品可在发布重试时保留原签名字节。

`client.PublishDefinition(budget, signed, traceparent)` 提交签名信封，`client.GetDefinition(budget, key, traceparent)` 读取确切定义。发布要求 HTTP 签名主体与制品绑定的发布者一致，并在 Registry 取得该流程的权限。成功返回复验过 seal 的 `DefinitionRecord`，包括生命周期、Catalog generation 和时间。发布的回执还须与原定义完全一致。损坏或错配的回执保留未知结果，可用同一制品和定义键重新确认。

`client.ChangeDefinitionLifecycle(budget, action, request, traceparent)` 提交激活、弃用或退休动作。`ExpectedSeal` 取自定义制品的 `Seal()`。原服务检查发布者权限、当前能力和持久引用，使用 `OperationID` 和 `Reason` 记录动作。第一次成功得到持久动作记录。复用同一操作可能读到其历史记录，查询当前生命周期使用 `GetDefinition`。

## 接入与配置来源

导入 `nasa/nasaga-runtime`，当前模块以源码替换接入，见 [快速开始](../docs/quickstart.md)。配置通过本组件的 Go 构造参数和宿主依赖显式注入，不自动读取 Rust 的统一 YAML。

[组件索引](../README.md) · [架构](../docs/architecture.md) · [运维](../docs/operations.md)

## Kafka 参与方

`StartKafkaCommands` 使用宿主配置的 `nafka.Source` 消费 `saga.command`。为每个专属主题配置 `ParticipantCommandRoute`，将 producer、租户、工作流、定义版本、摘要和步骤绑定到同一个 ParticipantExecutor。Kafka 访问控制必须限制主题写入者。源主题和对应的死信主题都要加入来源许可清单。配置稳定组名、正 MaxAttempts 和退避时长。

宿主循环调用 `DispatchNext(ctx)`。只有本地事务确认提交或 Inbox 确认重复后才手动确认。确定的错误命令直接隔离，确认回滚的业务失败按预算重试，资格暂失、提交或回滚未确认持续延期。正常返回或错误链含 `nafka.ErrConsumerDeadLettered` 时，调用组的 `Commit(ctx, record.ConsumerPartition)` 并等待位点回执。其他错误保留原始位点，失权后由新分配恢复。关闭消费组后再释放来源。

用 `NewKafkaResultPublisher(lane, topic)` 将结果 Outbox 接到专属 `saga.result` 主题。发布器校验原事件、沿用 Saga ID 分区并等待 broker 回执。回执丢失可能重投，协调端应按原事件去重。

## Redis Streams 参与方

`NewStreamCommandConsumer` 绑定一个 Stream、稳定 Group、唯一活跃 Consumer 名、`ParticipantCommandRoute` 和该生产者的 VerificationKeys。密钥按 key_id 轮换，HMAC-SHA256 覆盖流名、event_id、event、原文、链路存在标志和 traceparent，每段使用八字节大端长度。也可显式指定 ExclusiveProducer，此时必须由部署保证流只允许该生产者写入。集群须声明 KeyTag，原流、DeadLetter 与 MarkerPrefix 的首个标签必须相同。

先调用 `EnsureGroup`，已有组保持原前沿。新组由 ReplayFromBeginning 选择历史或最新位置。循环调用 `PollOnce`，每轮先 XAUTOCLAIM 再 XREADGROUP，各最多 Batch 条。Batch 为 1 至 10000，Block、MinIdle、HandlerTimeout 都使用整毫秒，Block 和 HandlerTimeout 取 1 毫秒至 1 分钟，每批处理预算不超过一小时。MinIdle 至少一毫秒，宜覆盖实际批次处理时间，MarkerTTL 为正整秒并覆盖重投窗口。

提交和重复才确认。认证或合同拒绝在同槽脚本中隔离后确认，瞬态失败、期限耗尽与提交未知留在 PEL。`Backlog` 提供未确认数量及最早条目时刻。`TrimStreamByGroupFrontier` 只删除所有组投递及待确认前沿之前的条目。结果使用 `NewStreamResultPublisher` 绑定目标流与 KeyID、Key 或独占写入声明，XADD 回执未知时保留原身份重投。

## gRPC 参与方

用 `NewGRPCCommandService` 生成 `nagrpc.Service` 并登记到启用双向 TLS 的监听器。为每个 `GRPCCommandBinding` 填写已验证客户端叶证书 DER 的 `sha256:` 加 64 位小写十六进制指纹和对应命令路由。允许新旧证书分别登记，同一指纹只能代表一个生产者。同一证书与定义步骤不能重复绑定。metadata 不授予身份。没有受信证书时返回 Unauthenticated。

`GRPCCommandMethod` 和 `GRPCResultMethod` 对应 `nasa.saga.transport.v1` 下两个服务的 Deliver。请求携带原始 envelope_json，响应使用 SagaDeliveryReceipt，消息类型在 `nasa/nasaga-runtime/sagapb`。只有单个合法的 traceparent 参与命令链路。

用 `NewGRPCResultPublisher(conn, timeout)` 连接协调端。宿主负责配置受信服务名、根证书和客户端证书，设置收发大小上限并在排干后关闭连接。未验证服务端证书时不会发送。已提交及重复允许确认，明确的确定性拒绝终止投递，空收据、未知枚举、可重试、RPC 超时和断连保留原事件重投。
