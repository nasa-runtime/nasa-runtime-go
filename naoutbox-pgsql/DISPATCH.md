# PostgreSQL Outbox 持久租约投递

需要独立聚合根轮转时，可显式选择[DispatchNextAggregate](AGGREGATE.md)：与global批次共用owner，每轮只尝试一个根的头事件；同根失败保持顺序，其它根可在后续轮次继续。该策略不提供跨根全局顺序，不与lane模式混用。

`PostgreSQLDispatcher.DispatchBatch`通过共享owner表的数据库租约和递增fencing token协调global单轮投递。候选按当前可见待投行的id升序，发布在数据库事务外进行，成功前缀在复验原owner的同一短事务中原子确认。事件跨重投保留原event_id，下游必须持久幂等。

当前提供global及独立lane的有界单轮，均可显式启用确定性失败预算及[租户在飞配额](QUOTA.md)。不创建后台调度、续租、发布任务或自动轮询；到龄终态由[独立保留角色](RETENTION.md)清理。宿主负责调度、退避和实际任务监督。不能用advisory lock代替共享owner协议，也不能以本地goroutine退出或日志恢复推断未知远端效果已经消失。

准备dispatcher会在尚未安装路由时冻结空声明。进程已经[安装非global路由](CHANNEL.md)时，此global入口在SQL前返回ErrMode；dispatch-global与dispatch-lane使用不同owner_role，不能同时领取同一事件。只显式映射global的声明仍可使用本入口。

## 准备与接入

迁移先执行[事件Schema](README.md#schema与共享模式)和DispatchOwnerSchema或等价DDL。后者创建public.outbox_dispatch_owner，五列分别为owner_role、lane、owner_id、fencing_token、lease_until_ms，使用字节精确的TEXT COLLATE C及BIGINT，主键固定为outbox_dispatch_owner_pkey(owner_role,lane)。构造只读核对永久普通表、无继承/RLS、五列内建类型与可空性、无生成或identity列、C排序及有效非延迟复合主键，不隐式DDL，不完整审计CHECK、触发器或权限。

```go
dispatcher, err := naoutbox_pgsql.NewPostgreSQLDispatcher(ctx, naoutbox_pgsql.DispatcherConfig{
    Source: source,
    MaxBatch: 64,
    MaxBatchBytes: 4 << 20,
    MaxPayloadBytes: 64 << 10,
})
if err != nil {
    return err
}
result, err := dispatcher.DispatchBatch(ctx, publisher, 64)
```

Source为固定原生pq、pgx来源或受管SQLTransactionBinding，保持原Identity代际和[natx提交证据](../natx/README.md)。所有控制动作通过该来源的独立短事务完成，不持有数据库事务跨网络发布，也不要求MaxSessions。连接池上限为1可运行；原总期限覆盖取池、控制事务、外部发布与收尾，不能在业务事务context中调用或准备dispatcher。来源不会按同名重新获取另一应用的权限。

## 持久权威与顺序

global角色固定dispatch-global，lane固定global。每轮生成独立随机owner_id；claim在单条INSERT或过期接管语句中写入owner、从数据库时钟起30秒的租约与递增token，只处理命名主键冲突。首次token为1，接管只允许原租约严格早于当前数据库毫秒时刻；token非正或租约损坏拒绝，到达BIGINT正数上限后不再接管，绝不回绕。其它唯一约束失败不能伪装成普通竞争。

claim事务明确提交后才交付本轮权威。未过期owner存在时返回Claimed=false，不领取或发布事件；COMMIT未知时，即使租约可能已落库，也不能凭本地变量继续外部动作。异常轮次保留到期门禁，不能删除owner行或重置token来加速接管。

候选读取短事务先FOR UPDATE锁定并复验原owner、token和未过期租约，再读取有限待投前缀，关闭结果流并确认提交后才发布。读取使用FOR UPDATE等待被锁定的头部，不跳过它领取更晚事件；原期限限制锁等待。id只说明当前可见候选顺序，不证明更小但尚未提交的事件事务已经结束。参与者若采用跳过锁定行的读取策略，其被锁头部顺序边界须另行考虑。

每条外部发布前，续租必须匹配原owner、token及尚未过期租约，并明确提交；过期后原实例不能续活或继续新后缀。数据库确认短事务再次锁定同一owner行，持锁期间复验与事件更新不可被接管者穿插。UPDATE只作用于精确id、event_id、global及原待投状态；零更新或任一行漂移使整个成功前缀回滚，不能将较早行另行提交。

全部数据库结果确认后，正常轮次仅按原owner与token把租约提前置零。被接管的旧实例不能缩短新owner的租约。SQL、取消、失权、publisher panic或Goexit均不提前释放；数据库时钟到期后其它owner可以接管。

## 发布期限与真实责任

Publisher同步执行，只有明确接纳或业务去重成功才能返回nil。每条使用原轮次预算内最多25秒的子context，不重置原总期限；每条发送前的续租为30秒，不在发布期间后台续租。

子context到期会请求发布端停止，dispatcher仍等待实际调用与defer退出，不能丢弃仍运行的工作。迟到nil保留下游接纳事实，同时停止新后缀；若原owner仍有效，原成功前缀仍可确认。实际调用拖过租约到期后，原实例不能再确认或发送后缀。已经开始的外部I/O不能由数据库fencing撤销；租约过期接管期间，旧调用仍可能产生远端效果，因此必须按稳定event_id幂等，不能从owner互斥推导跨资源exactly-once或所有历史调用的完成顺序。

普通DispatchBatch对Terminal或Transient错误均只停止后缀，不累计attempts、标死或删除事件。成功前缀仍须通过原权威确认。publisher异常发生在报告交付前时，不确认本批，已经被接纳的前缀可能重投。终态日志失败同样不能撤回接纳或已提交的事实。

## 独立lane租约投递

先在任何组件准备前安装至少包含一个非global目标的[冻结路由](CHANNEL.md)，再准备固定单通道的PostgreSQLLaneDispatcher：

```go
dispatcher, err := naoutbox_pgsql.NewPostgreSQLLaneDispatcher(ctx, config, "orders")
if err != nil {
    return err
}
result, err := dispatcher.DispatchBatch(ctx, publisher, 64)
```

config为相同的DispatcherConfig，来源、批次、字节与正文预算沿用上述边界。构造只读审计完整历史路由及事件、owner表合同；非法名称、未开启lane模式或历史冲突均拒绝。执行器只保留单个冻结channel和原来源，值副本共享唯一轮次资格，不建立按lane增长的全局状态或后台工作。

共享owner主键为`(owner_role='dispatch-lane', lane=channel)`，随机owner及递增token限定本轮权威。lane模式的global回退通道同样使用dispatch-lane角色；未分片入口的`(dispatch-global,global)`是另一份权威，不能混用。相同lane的全部语言和进程竞争同一owner行，不同lane独立推进；共享表参与者必须统一路由和协议。

claim、续租、复验与释放均绑定原角色、lane、owner及token。claim提交未知不交付资格，每次发布前原续租明确提交后才调用下游；失权立即停止后续动作。候选事务锁定并复验原owner，再按精确channel、待投状态及id升序读取有界批次，等待被锁头行，不跳过它。完整字段、路由归属和字节预算核对及读取事务提交完成后才发布，错lane记录使整批拒绝，不自动搬移。

成功前缀在一个短事务中再次锁定原owner并更新精确id、event_id、channel及待投状态，全部精确一行并COMMIT确认后才计Acknowledged。零回执、任一更新失败或提交未知不交付整前缀确认；数据库可能已经提交未知结果，不能因此重放发布或SQL。旧owner不能确认或释放接管者的新token。异常轮次不提前释放，租约等待数据库时钟到期，token耗尽不回绕。

首个发布失败阻塞本lane后缀，普通入口不累计attempts或进入死信。显式DispatchBatchWithDLT可按下述预算使确定性失败行退出本lane的待投集合。其它lane可继续工作，外部发布不持有SQL事务，因此同一来源连接池上限为1也可在其等待时运行其它lane的短事务；仍须满足来源事务额度和宿主并发限制。

每条发布使用原总预算内最多25秒的子context，期限到达仍等待真实Publisher和defer退出，迟到接纳保留Report并停止新后缀。原SQL Source的在途数只覆盖短事务，外部发布期间可以为0，不能替代执行器InFlight。受管应用应把精确dispatcher业务接口登记为资源，并在完整Handle.Use内同步调用，或用完整受监督任务覆盖轮次及最终日志；保护入口后必须等待这些真实责任，再关闭池和日志。

停止来源后，迟到Publisher的接纳不能授予新的确认事务：报告可保留Published而Acknowledged为0，持久行仍待投并由后续owner幂等收敛。关闭观察超时不提前归还完整资源借用。每轮核对冻结配额策略：空声明拒绝任何账本，非空声明要求全部受限租户已初始化，成功前缀与所需名额释放同事务提交；日志只输出固定类别和数量，不包含lane、owner、token或事件材料。

## 显式确定性死信预算

PostgreSQLDispatcher与PostgreSQLLaneDispatcher均提供`DispatchBatchWithDLT(ctx, publisher, limit, maxAttempts)`。lane入口的失败事务使用原dispatch-lane角色、lane、owner和token；先锁定并复验该owner，再按精确id、event_id、channel和待投状态读取旧计数并比较更新。channel为global的回退lane也使用dispatch-lane角色，不借用未分片global权威。计数、dead与dead_at_ms同事务原子提交，COMMIT未知不交付FailedAttempts或DeadLettered，也不自动重做失败计数。

`DispatchBatchWithDLT(ctx, publisher, limit, maxAttempts)`显式启用失败轮次预算，maxAttempts为1至2147483647。启用表示接受：达到阈值后，这个事件不再阻塞待投流，其后同聚合事件可以先于它落地。全部共享参与者须统一阈值与失败分类，不能将它作为无业务取舍的通用重试设置。

只有发布端直接交付核心封闭Terminal分类，首个失败事件才计一次attempt。Transient、未知网络结果、取消、期限、包裹后的Terminal或无法识别的错误均不消耗预算；普通DispatchBatch同样不计。Terminal不证明历史未知attempt没有远端效果，下游仍须按稳定event_id幂等，宿主须按业务事实处理死信。

成功前缀先在原确认事务中提交，随后另开一个短事务处理首失败。该事务先FOR UPDATE锁定并复验原未过期owner及token，再按精确id、event_id、global和待投状态锁定失败行，校验非负且尚未耗尽的INT计数。计数CAS、dead和数据库epoch毫秒dead_at_ms同语句更新，整个事务明确提交后才交付FailedAttempts及DeadLettered。失权、行漂移、负数、上限耗尽、非一行回执及提交失败均拒绝，不回绕计数或修改已离流事件。

失败记账COMMIT被拒绝时，FailedAttempts为0、DeadLettered为false，持久计数与时刻全部回滚；此前另一个事务中已确认的成功前缀仍保留。COMMIT未知时两个字段也保持零值，但数据库可能已完成计数与死信转换，原CommitUnknown证据继续保留，不自动重试本轮。确认后的释放租约或诊断失败不能撤回已知死信事实。进入死信不改写Report.FirstError，不增加Published或伪装下游已接纳。

该入口按冻结声明在死信离流时同事务释放名额，不删除事件，不支持死信回放、人工审批或归档；独立保留角色清理死信时仍需批准和真实归档收据。不得直接重置dead、attempts、dead_at_ms模拟业务回放。死信事务先提交再输出WARN，诊断、释放及实际轮次退出前继续保留轮次资格；异常观察不提前释放原租约。后续普通投递会跳过持久dead行。

## 结果、预算与关闭

DispatchBatch同时返回DispatchResult和error，必须检查两者。Claimed只说明本轮曾确认取得租约，不是继续使用它的凭证；Report.Total为验证后的候选数，Published为逐条下游nil确认数，FirstError为首个安全发布错误。publisher普通失败可能仅体现在FirstError中，err为nil不能替代检查报告。

Acknowledged在整个成功前缀COMMIT明确确认后才一次增加。确认事务被拒绝时为0；COMMIT未知时也为0，但数据库可能已经提交全部前缀。原CommitRejected、CommitUnknown及驱动证据经errors.Is/As/Unwrap保留，不自动重试事务或发布。释放租约失败发生在确认之后时，Acknowledged仍保留真实确认数。Report.IsComplete只判断下游前缀，不能替代error及Acknowledged。Claimed=false的零报告不表示完成投递；已取得租约且无候选的报告可以正常完成。

FailedAttempts及DeadLettered只由显式预算入口交付已提交的失败记账事实，普通投递保持零值；零值不能证明一次未知记账事务没有落库。

MaxBatch为1至1024，limit须在此范围；MaxPayloadBytes为0至1MiB，MaxBatchBytes为1至256MiB。查询在数据库侧限制所有不定长元数据及正文返回量，超限值不会送给发布端。批次按固定128字节加全部字段与正文的逻辑保留量计费，候选、下游副本及驱动编码另有有界开销；字节预算不足只取可容纳的有序前缀，头行本身超预算返回ErrDispatchBudget，不跳过头行。损坏事件或owner返回ErrDispatchCorrupt。

同一dispatcher及其值副本仅允许一个实际轮次，忙时立即ErrDispatchBusy，无内部排队。InFlight覆盖取池、控制事务、实际发布、defer与最终日志，全部退出后才归零。来源的事务额度另行限制各短事务；调用观察期限不能把仍在执行的工作视为完成。

受管应用通过[napp绑定](../napp/README.md)传入SQLTransactionBinding，并让受管任务正文或精确dispatcher资源的Handle.Use覆盖完整DispatchBatch。只持有事务绑定并不等于在网络发布期间保留了整个任务或组件的借用，不能泄漏为未等待的后台工作。停止新任务并等待实际轮次及资源借用后，才允许关闭SQL来源与独占池。

Source.StopAdmission会拒绝该轮随后需要新进入的续租、确认或释放短事务；已接纳但未确认的事件保留重投，不能伪造数据库确认。来源短事务排干也不等于外部Publisher已经退出，完整任务或dispatcher资源的实际借用仍须保持依赖。旧绑定或旧资源退役后不能转向同名新应用。

未分片入口准备及每轮claim前检查拒绝已有非global通道事实；空配额声明拒绝任何账本，非空声明要求全部受限租户已初始化。全部共享参与者须接流前统一冻结路由与配额模式，运行中不能单方面改动路由、配额、表、触发器、编码、owner或事件状态；事实检查无法发现尚未落库的其它进程配置。宿主维护表规模、索引、备份和保留期，不能删除待投责任缓解空间压力。

诊断通过nalog固定有界门禁记录失败、竞争、本地忙、执行前取消与恢复，不输出SQL、owner、token、事件、租户、正文或原错误。ErrDispatchBackend默认摘要安全，原证据仅供授权宿主显式检查。
