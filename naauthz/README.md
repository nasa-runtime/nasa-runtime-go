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

当前不提供JWT/JWKS认证、OAuth metadata、HTTP中间件、路由覆盖审计、原子热更新登记、对象级授权或统一配置装配。
宿主须先完成认证和路由审计，再将本次冻结裁决用于实际业务门禁；允许结果不能代替下游数据面的租户授权。
