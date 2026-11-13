# naauthz

`naauthz`把路由scope策略、已验证主体材料、公开入口豁免和未命中缺省冻结为完整裁决快照。
请求始终用同一份策略材料执行All或Any检查；显式策略优先于公开入口豁免，非法快照及非法route标识拒绝访问。

本包只做授权裁决，不认证token。主体的sub、client_id、tenant及scope必须由上游验签并校验claims后交付，
不能从请求自报字段、任务标识或日志context推导认证身份。构造主体只复制材料，不证明其来源可信。

## 使用与裁决顺序

```go
policies, err := naauthz.NewPolicySet([]naauthz.RoutePolicy{{
    RouteID: "orders.read",
    RequiredScopes: []string{"orders:read"},
    Mode: naauthz.RequireAll,
}})
if err != nil {
    return err
}
snapshot, err := naauthz.NewDecisionSnapshot(policies, naauthz.SnapshotConfig{
    Generation: 1,
    Unmatched: naauthz.UnmatchedDeny,
    ExemptRoutes: []string{"health.ready"},
})
if err != nil {
    return err
}
principal, err := naauthz.NewPrincipal(verifiedPrincipalConfig)
if err != nil {
    return err
}
decision := snapshot.Decide("orders.read", principal)
if !decision.Allowed {
    return forbidden
}
```

宿主导入`nasa/naauthz`，自行提供`verifiedPrincipalConfig`和拒绝响应。route ID必须来自受信路由审计的稳定标识，
不能用每次URL实例值动态建策略。ID与scope精确匹配，不trim、改变大小写或归一Unicode。

1. 显式策略命中时，All要求全部scope，Any要求至少一个；缺失原因分别为DenyMissingRequiredScopes及DenyNoMatchingScope。
2. 没有显式策略且route在ExemptRoutes时允许。豁免不能绕过已有策略，也不产生Observe未命中证据。
3. 其余未知route按UnmatchedPermit、UnmatchedObserve或UnmatchedDeny处理，缺省必须显式选择，零值配置拒绝。

`Decision`的Allowed是唯一允许标志。Matched、Exempt分别说明策略与公开入口路径；
Observe只对未豁免的未命中产生Observed=true，仍允许请求，由宿主记录该证据。本包不自动输出日志或安装计数器。
All拒绝时MissingScopes按UTF8原字节排序，返回列表与策略内部存储独立，不包含主体身份或租户正文。
nil或零值主体具有匿名空scope；显式scope要求仍须由已授予集合满足，不能因主体身份非空而自动通过。
零值快照及空、全空白、非法UTF8或超长route标识始终拒绝，不落入Permit缺省。

## 主体与不可变事实

`PrincipalConfig`保留可选Subject、ClientID和Tenant的存在事实，空字符串与未声明字段可以区分。
AuthenticatedIdentity优先选择非空白Subject，否则选择非空白ClientID，返回原文而非trim后的身份。
Tenant保留独立存在标志，Scopes返回排序去重的独立副本；主体句柄的默认格式化、JSON及结构化日志不展开材料。

策略、scope、豁免和身份均在完整预检后复制。修改输入切片、身份指针、返回列表，或重赋公开策略句柄，
不会改写已构造快照。Generation是宿主指定的正业务策略代次，只关联当前快照，不是租约、令牌或外部访问资格。
构造和裁决没有IO、后台任务或全局安装；快照可并发读取，不提供关闭权或可变策略更新入口。

## 原子策略登记与覆盖门禁

NewPolicyRegistry(initial, unmatched)建立初始代次为1的独立登记域。Snapshot一次读取当前完整帧；
需要同请求进行多次裁决时固定该快照，随后登记表更新不会改变它。单次Registry.Decide也只读取一个完整帧。

Reload(candidate)保留当前未命中政策；ReloadWithUnmatched(candidate, unmatched)同时替换候选及缺省。
候选必须先由NewPolicySet完整构造。nil或零值候选、结构失败、覆盖失败及代次耗尽都保留last-good，
不会消耗代次。成功发布把策略、缺省、公开入口豁免、覆盖账目及新代次一次交换，不能跨次读取拼接授权材料。

InstallCoverage接收CoverageConfig中的完整Routes、其ProtectedRoutes子集及同时生效的Unmatched政策。
两列表各最多MaxRoutes项，每项沿route文本上限，去重前计费；目录外保护名称拒绝。
当前策略指向目录外route时使用ErrDanglingRoutes；Deny下受保护route没有策略时使用ErrUncoveredRoutes。
Permit或Observe允许尚未覆盖的受保护入口，但CoverageAudit明确保留Covered与Uncovered数量。
CoverageFailure的普通错误摘要不展开名称，Routes方法向授权宿主交付独立排序的完整违规列表。

完整目录减去受保护子集生成公开入口豁免，显式策略仍优先。后续每次Reload均按同一冻结合同复验，
合同只允许安装一次；与原目录及当前缺省完全相同的重试幂等，不推进代次，枚举顺序和重复输入不改变集合身份。
不同合同不会覆盖已安装目录，失败安装不会改变原缺省、豁免或请求视图。

首次安装覆盖也推进代次，因为它会改变实际裁决材料，已经持有的旧快照继续保留原代次。
代次达到uint64最大值后拒绝任何需要推进的发布，不回绕；同合同幂等重试仍可返回原账目。
DecisionSnapshot.Coverage从该请求原快照读取同代账目，不读取随后更新。登记表是进程内策略发布，
没有持久化、多进程共识、运行期路由重建、请求撤回或下游数据fencing；上游仍须保证route ID来自已审计路由。

## 容量与失败边界

| 项目 | 上限 |
| --- | --- |
| 策略条目及公开入口条目 | 各1024，重复策略route拒绝；重复豁免合并但输入仍计费 |
| route ID | 1024个UTF8字节，非空且不能全空白 |
| 单个scope | 256个UTF8字节，非空且不能全空白 |
| 每策略scope输入 | 256项，去重前计费；required集合不能为空 |
| 整批策略scope输入 | 16384项，去重前计费 |
| 整批策略文本 | 1MiB，route及全部scope出现次数累计 |
| 主体scope输入 | 1024项，去重前计费 |
| 主体身份字段 | sub、client_id、tenant各1024个UTF8字节 |
| 主体完整文本 | 64KiB，三个身份字段及全部scope出现次数累计 |

单字段语义错误使用ErrPrincipalInvalid、ErrPolicyInvalid或ErrSnapshotInvalid，整批容量使用ErrCapacity。
完整候选失败不交付半份主体、策略或快照；这些预算不代表调用者原输入、全部并发结果或进程RSS的上限。
返回句柄不输出材料正文；业务需要读取身份或缺失scope时须显式调用相应入口并自行控制后续使用。

## 同请求对象授权

NewRequestSecurityContext接收SecurityContextConfig中的已验证Principal、原DecisionSnapshot和可选ObjectAuthorizationOwner。
请求上下文固定原主体和完整路由帧，DecideRoute、PolicyGeneration、RouteSnapshot与每次对象调用使用同一代事实。
后续策略热更新、输入句柄重赋或返回主体句柄重赋不会改变原请求；nil主体仍按匿名空scope处理。

宿主实现ObjectAuthorizer.AuthorizeObject(ctx, request)，由真实owner、租户或ACL关系决定ObjectPermit或ObjectDeny。
ObjectAuthorizationRequest通过只读方法提供原Principal、Action、ObjectType、ObjectID与PolicyGeneration。
策略代次只关联原路由事实，不是外部租约或fencing令牌；provider应只做授权读取，不代替实际业务写入。

NewObjectAuthorizationOwner显式配置Provider、正Timeout和1至1024的MaxInFlight，不采用隐式无限并发。
Timeout超过365天收敛到365天；每次调用仍受业务context更早的取消或期限约束。没有等待队列，容量不足使用ErrObjectCapacity。
同一个owner应在其服务域复用，不要按请求创建新owner来绕过并发边界。借用provider自身的关闭权仍属于宿主。

RequestSecurityContext.AuthorizeObject只有在预算内明确ObjectPermit才返回nil。明确拒绝使用ErrObjectDenied，未配置使用ErrObjectUnavailable，
provider错误、panic、Goexit及未知/零值裁决统一使用ErrObjectProviderFailed，期限耗尽使用ErrObjectTimedOut，原取消使用context.Canceled。
动作和对象类型各最多256个UTF8字节，对象标识最多4096个UTF8字节，均须非空且不能全空白，原文不归一化。
本方法不自动重做路由裁决；宿主须先针对受信route调用DecideRoute并检查Allowed，再执行对象授权及业务门禁。

超时和取消会通知provider，并使当前观察失败封闭；无法强制终止不响应context的Go调用。
仍在执行的provider继续占用实际名额，其同步终态日志也包含在该责任内；迟到Permit不能重新放行原请求。
Close先永久停止新调用，再等待实际调用与关闭日志全部完成；观察超时可再次等待，不提前释放容量或关闭宿主provider。
StopAdmission仅做无IO撤权，适用于应用的短保护阶段；随后调用Wait承担停止日志及实际排干，Close等价于完整Wait。
Snapshot提供Pending、Closing及Closed，原请求持有的旧owner不会改绑同名新owner。

对象owner借用nalog.For("naauthz")。准备、停止准入及实际排干为INFO，取消为INFO，期限/容量/已关闭拒绝为WARN，provider异常为ERROR。
固定八类事件限频，非法声明及provider缺失为WARN，后续正常调用只记录恢复观察与抑制数，不表示先前业务已重试成功；正常对象拒绝不逐条记录。
日志不展开主体、租户、动作、对象标识、provider错误或panic正文；宿主负责初始化与关闭日志。

本包不提供JWT/JWKS认证、OAuth metadata或统一配置装配；静态HTTP授权接线见[naweb](../naweb/README.md)。
应用共享准入、最小HTTP资源与provider依赖排干见[napp](../napp/README.md)的NewAuthorizationComponent。
路由目录必须由宿主审计后显式交付。
宿主须先完成认证和路由审计，再将本次冻结裁决用于实际业务门禁；允许结果不能代替下游数据面的租户授权。
