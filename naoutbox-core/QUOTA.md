# 冻结租户配额候选

TenantQuotas保存有限、不可变的受信租户到在飞事件上限声明，供持久适配器比较完整配置。它只准备候选，不安装全局策略、不预留或释放额度，也不创建、初始化或对账数据库账本。[MySQL适配器](../naoutbox-mysql/QUOTA.md)和[PostgreSQL适配器](../naoutbox-pgsql/QUOTA.md)支持显式安装、初始化和原子记账，两者分别执行自身数值与事务边界。

## 声明与查询

```go
quotas, err := naoutbox_core.NewTenantQuotas(ctx, map[string]uint64{
    "tenant-a": 1000,
    "tenant-b": 0,
})
if err != nil {
    return err
}
limit, limited, err := quotas.LimitOf("tenant-a")
```

租户只能来自宿主已认证的业务上下文，候选构造不执行认证，不从payload、aggregate_id或自报header确定身份。名称沿用OutboxWriteContext：1至256字节合法UTF-8，无NUL及Unicode控制字符；不trim、不改变大小写、不归一化Unicode。大小写、尾空格与组合形式不同的身份各自独立。

最多MaxTenantQuotas即1024条，先完整校验再复制键和值，调用完成前输入map不得并发修改。交付后修改原map不影响候选，值副本共享同一不可变内容，没有更新或清空入口。nil和空map均为有效空声明；nil或零值TenantQuotas无效，查询明确拒绝，不能伪装成不设限。

LimitOf返回原uint64值、是否已配置及错误。已配置的0返回`0, true, nil`，声明禁止新增；未配置返回`0, false, nil`，声明不设限。两者不能合并或用零值判断代替limited。查询只读，不执行SQL、预留、授权或任何额度耗尽裁决。

## 数值与完整声明

候选保留完整uint64范围，不经浮点数、截断、饱和或符号转换。不同持久协议的边界仍须分别满足：

| 使用域 | 上限范围 |
| --- | --- |
| 核心候选 | 0至18446744073709551615 |
| MySQL共享配额协议 | 0表示禁止新增，正值最多18446744073709551615 |
| PostgreSQL共享配额协议 | 1至9223372036854775807，0与超出BIGINT的值拒绝 |

候选有效不表示它可以安装到任意后端，更不能把不兼容值改写成另一种额度。创建候选不会让现有持久store开始记账；真正启用还需要原事务中的预留、目标身份重复处理、已初始化账本、投递或死信离流的原子释放，以及全部共享参与者一致的策略。

Equal逐项比较全部精确租户与上限，输入map顺序无影响。增加、删除或更改任一租户都不相等，显式零上限与省略该租户不同。无效对象始终不等；后端安装者应比较完整声明，不能只比较某次请求的一个查询结果后换用配置。

TenantQuotaExceededReason定义稳定原因`outbox_tenant_quota_exceeded`。候选构造和查询只进行配置检查，不会产生实际额度耗尽结论；非法身份或无效对象返回ErrInvalid。

## 预算与观察

Snapshot只返回Valid、Enabled、Tenants及RetainedBytes。Enabled仅表示候选声明非空，包括含零上限的声明，不表示持久记账已经生效。逻辑材料最多264KiB，按每租户最多256字节加8字节上限计数，不包含map、字符串头或其它Go堆开销。普通及详细格式化不输出租户或上限；LimitOf、Equal和Snapshot均为无I/O的只读有界操作。

原context覆盖校验、复制及最终观察，交付前取消返回原错误和nil候选，不按步骤续期。日志panic或Goexit不交付候选，也没有后台执行者代替调用者退出；调用方仍须等待构造及真实日志结束。

准备完成INFO，非法或超限声明有限ERROR，原预算结束WARN，后续有效准备INFO恢复，固定两类门禁记录抑制数，不按租户或上限创建诊断状态。观察借用nalog.For("naoutbox-core")，不输出租户、额度、SQL或原错误。准备完成只描述候选，不授予任何数据库写入权威。
