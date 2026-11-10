# MySQL Outbox 有界投递

`MySQLDispatcher.DispatchBatch`在原数据库的唯一会话锁下，按当前可见待投行的`id`升序读取一个有限批次，逐条等待下游接纳，再确认成功前缀。它与同表global模式的dispatcher共享锁名和持久状态。事件跨重投保持原`event_id`，消费者须按此身份幂等；网络接纳与数据库更新之间仍有重复窗口。

当前提供global及独立lane的单轮投递，均支持显式确定性失败预算及可选[租户在飞配额释放](QUOTA.md)。不创建后台任务或自动调度；到龄终态由独立[保留角色](RETENTION.md)清理。宿主负责调度频率、退避和任务监督，不能通过删除待投记录缓解容量。

准备dispatcher会冻结尚未安装的空路由声明。若进程已经[安装非global路由](CHANNEL.md)，此global构造器在SQL前返回ErrMode；不能混用global锁与lane锁取得同一批事件的权威。显式只映射global的声明仍可使用本入口。

## 准备与来源

迁移先执行[共享Schema](README.md#schema和共享模式)，然后准备事务与独占会话入口。两者必须属于同一冻结Identity代际，实际驱动为原生`github.com/go-sql-driver/mysql`；Source须显式启用MaxSessions。

```go
dispatcher, err := naoutbox_mysql.NewMySQLDispatcher(ctx, naoutbox_mysql.DispatcherConfig{
    Source: source,
    Sessions: source,
    MaxBatch: 64,
    MaxBatchBytes: 4 << 20,
    MaxPayloadBytes: 64 << 10,
})
if err != nil {
    return err
}
result, err := dispatcher.DispatchBatch(ctx, publisher, 64)
```

Source用于准备时的只读schema核对；Sessions承载每轮全部claim、读取、外部发布与确认，无须在持锁时等待第二条连接，连接池上限为1也可运行。构造还会实际借用一次独占会话，核对连接字符集、自动提交与共享模式，并等待其物理退役。构造不执行DDL，不取得池关闭权；不能在业务事务context中准备或投递。

受管应用分别通过`napp.BindSQLTransactions`和`napp.BindSQLSessions`取得两个同代际绑定。不要保存Handle.Use借出的原资源。受管轮次须在任务正文或登记的dispatcher业务接口借用内同步完成，保留最终dispatcher日志责任；停止新任务并等待实际轮次退出后才允许关闭依赖。来源的会话借用本身覆盖外部发布、SQL、物理退役与原生会话日志。旧绑定退役后不转向同名新应用。

全部连接必须固定相同数据库、utf8mb4字符集与自动提交配置。部署需要[独占SQL会话](../natx/SESSION.md)要求的直连或固定服务端会话代理；事务级、语句级代理不能作为锁权威。运行期间不得用其它入口改变同池连接的数据库、事务状态、字符集或会话锁。

## 权威、顺序与确认

跨进程锁名为`SHA2(CONCAT('nasa-outbox:',DATABASE()),256)`，GET_LOCK等待时间固定为0。其它owner持锁时返回Claimed=false，不读取或发布事件；NULL及异常结果保留为失败。即使未取得锁，原独占连接也必须真实退役；关闭失败不能被普通争锁结果掩盖。

取得锁后只读取`dispatched=0 AND dead=0`的可见行，按id升序并限制行数。id表达当前候选顺序，不证明更小但尚未提交的事务已经结束。每次外部发布与持久确认前，都在原物理连接复验`IS_USED_LOCK(...)=CONNECTION_ID()`；失权或证据缺失立即停止后续动作。确认UPDATE还在语句内要求原锁归属、精确主键、按字节比较的event_id、global通道及原待投状态，更新一行才计为已确认。

Publisher只有明确接纳或业务去重成功后才能返回nil。Report保留已接纳前缀，首个Terminal或Transient后停止发布后缀；普通DispatchBatch不标死或累计attempts。正文和trace向发布端提供独立副本，租户归因仅取持久tenant列。整个候选批次先完成边界校验，非法行不能在前缀已发布后才被发现。

全部下游发布结束后，按顺序逐行确认成功前缀，不使用id范围更新。中间确认失败时，更早确认可以已经持久化，未确认行仍可能重投。外部接纳和数据库确认不在同一事务中；进程退出、取消、回包丢失、publisher异常及最终日志异常都不能成为消费者免除幂等的依据。publisher panic或Goexit在函数返回报告之前发生时，不确认本批任何行，已经接纳的前缀可能再次出现。

作用域结束始终弃置物理连接，不依赖显式RELEASE_LOCK成功推断可以复用。首次物理关闭未确认会沿natx合同永久停止来源的新事务和会话，后续成功不能抹掉该证据。实际SQL、Publisher、驱动Close及其defer都必须收敛；观察超时不能伪造完成。

## 独立lane投递

先在任何store或dispatcher准备前安装至少包含一个非global目标的[冻结路由](CHANNEL.md)，再为每个需要消费的精确通道创建MySQLLaneDispatcher：

```go
dispatcher, err := naoutbox_mysql.NewMySQLLaneDispatcher(ctx, config, "orders")
if err != nil {
    return err
}
result, err := dispatcher.DispatchBatch(ctx, publisher, 64)
```

config为相同的DispatcherConfig，批次、字节和正文预算与未分片入口一致。单个执行器只保留一个冻结channel及原来源，副本共享唯一轮次资格；不同实例通过数据库锁竞争，不建立按lane增长的全局状态。名称使用核心精确边界，非法名称、通配符或未开启lane模式在SQL前拒绝。新建执行器执行完整路由和历史事实审计，不改变路由或重分片。

共享锁名为`SHA2(CONCAT('nasa-outbox:',DATABASE(),':',channel),256)`，channel使用绑定参数；GET_LOCK等待0，持锁的唯一物理会话承担读取、外部发布、确认和实际退役。未获得锁不读取事件。lane模式的global回退通道须以channel为global创建本执行器，它的锁与未分片MySQLDispatcher不同；同表全部参与者必须统一使用lane协议，不能同时运行未分片消费者。

读取按精确字节过滤channel，候选id升序，终态与死信行不参与。整批字段、正文、路由归属和预算在首次外部发布前检查；错误映射的行使整批拒绝，不能重新计算后搬入其它lane。数据库的过滤工作仍与索引和表规模有关，有界返回不代表固定扫描成本。

每次发布和确认前复验同一lane锁归属；失权或缺乏证据立即停止。确认UPDATE同时要求原lane锁、精确channel、主键、event_id及待投状态，精确更新一行才计Acknowledged。已接纳前缀逐行确认，某次确认失败时更早确认可能已持久化；成功应答丢失仍不虚构确认或重放SQL。

首个发布失败阻塞本lane后缀，普通入口不累计attempts或移入死信。显式DispatchBatchWithDLT可按下述预算使确定性失败行退出本lane的待投集合。其它lane具有独立锁，可以继续推进；仍需足够的会话和连接池容量，单个池只有一条连接时它不能同时承载两个未退出轮次。等待超时、Publisher或日志异常、Rows.Close及驱动Close阻塞均沿原实际责任排干，InFlight包含最终观察，不能通过取消释放本地轮次资格。

每轮复验字符集、自动提交和冻结配额模式；空声明拒绝任何账本，非空声明要求完整初始化集合，确认与所需额度释放原子生效。读取时对候选再次检查冻结路由；这不能发现尚未写入事实的其它进程配置，部署一致性仍由宿主保证。发布端与持久确认之间的重复窗口、事件幂等、原期限与受管应用关闭顺序沿用上述合同。日志只记录固定模式和数量，不输出channel、事件或SQL。

## 显式确定性死信预算

`DispatchBatchWithDLT(ctx, publisher, limit, maxAttempts)`显式启用失败轮次预算，maxAttempts须为1至2147483647。这个入口意味着调用方接受：达到阈值后，该事件退出待投集合，其后同聚合事件可以先于它落地。阈值与失败分类由全部共享参与者统一，不能把死信当作无业务影响的通用重试设置。

MySQLLaneDispatcher使用相同签名，预算只作用于固定lane的首个确定性失败。读取旧计数要求精确id、event_id、channel及待投状态；更新同时比较原计数和原lane锁归属，计数、dead与dead_at原子生效，不能借另一个lane或未分片锁修改该行。lane=global仍使用带global后缀的lane锁。全部共享语言和进程须统一阈值与失败语义。

先确认本轮已接纳前缀，再处理首个失败行。只有发布端直接交付核心封闭Terminal分类才计一次attempt；Transient、未知网络结果、取消、期限、包裹后的Terminal及无法识别的错误均不计。Terminal也不证明历史未知attempt没有远端效果，消费者仍须幂等，宿主须按业务事实处理死信。

失败更新在原物理会话复验共享锁，读取精确待投id与event_id的旧计数，再以旧计数CAS、global、原待投状态及服务端锁归属为条件，在一条自动提交UPDATE中增加attempts。达到阈值时同语句设置dead=1和数据库CURRENT_TIMESTAMP(6)的dead_at；不会删除事件或自动补发其它消息。负计数、已达到有符号INT上限的计数、失权或候选漂移均拒绝，不回绕、不修改已投递或已死信行。

FailedAttempts仅在更新回包与恰好一行回执确认后交付新计数；DeadLettered只说明该次已确认更新令事件进入死信。回包丢失时两者仍为零值，但数据库可能已记账或标死，error保留原证据；不能因为零值再执行同一轮。已确认成功前缀不会因随后预算更新失败而回滚。进入死信不改变Report.FirstError或伪造Published，下一轮普通投递会跳过持久dead行。

普通DispatchBatch完全不消耗预算。该入口按冻结配额在死信离流时原子释放名额，没有死信回放、人工审批或归档；到龄死信清理由独立保留角色要求批准与真实收据。不得直接改写dead、attempts或dead_at模拟业务回放。死信状态先落库再输出WARN，实际日志及会话退役退出前仍保留轮次责任。

## 结果与边界

DispatchBatch同时返回DispatchResult和error，必须检查两者：

- Claimed仅说明本轮曾取得原锁；结束时连接已退役，不是继续使用锁的凭证。
- Report.Total为本轮完成验证并提交发布的批次大小；Published为下游逐条nil确认数，FirstError保留首个安全发布错误。
- Acknowledged仅计UPDATE回包与RowsAffected均确认的前缀。它小于Published时，后缀可能尚未更新，也可能已更新但回包丢失。
- error为参数、来源、读取、权威、确认或实际关闭失败。publisher普通失败可以仅体现在Report.FirstError中；err为nil不能代替检查发布报告。
- FailedAttempts与DeadLettered仅由显式死信预算入口交付确认事实，普通投递保持零值；零值不证明一次未知更新没有落库。

Claimed=false时零报告不表示完成投递；Claimed=true且空候选时，Report.IsComplete为true。Report.IsComplete只判断下游前缀，不证明数据库确认全部成功，仍须检查error及Acknowledged。确认回包丢失不套用SQL事务的CommitUnknown枚举；原驱动与natx会话证据由errors.Is/As/Unwrap保留，不能把未收到确认当作未执行，也不自动重试这一轮。

MaxBatch为1至1024，单次limit不得超过它；MaxPayloadBytes为0至1MiB。查询在数据库侧按正文长度投影，超限正文不传给发布端。MaxBatchBytes为1至256MiB，按每行固定128字节加全部事件字段与正文的逻辑保留量计费；候选、发布副本及驱动缓冲另有有界开销。字节预算不足时只取能容纳的有序前缀；头行本身超预算返回ErrDispatchBudget，不能跳过头行改变顺序。非法持久身份、字段或正文返回ErrDispatchCorrupt，须由宿主核对持久事实。

同一个dispatcher及其值副本只允许一个实际轮次，忙时立即ErrDispatchBusy，不创建内部等待队列。资格覆盖取池、发布、确认、物理退役和最终日志；InFlight在这些责任全部退出前保持1。不同dispatcher仍由数据库锁协调，来源的会话容量另外约束取池等待者。ctx是原轮次总期限，每条事件和SQL都不续期；取消后不能继续发布尚未开始的后缀，已经开始且未返回的发布仍由原轮次承担。

未分片入口准备及每轮会话检查拒绝已有非global通道事实；空配额声明拒绝任何账本，非空声明要求全部受限租户已初始化。全部参与者必须在接流前统一冻结路由与配额模式。检查无法替代对尚无持久事实的其它进程配置的约束，也不允许运行中由外部写者改写事件、状态或启用不同模式。schema、触发器、权限和表规模继续由宿主迁移与运维维护。

内部诊断通过nalog固定有界门禁记录失败、容量拒绝、正常争锁、发送前取消与后续恢复，不输出SQL、事件身份、租户、正文或原错误。ErrDispatchBackend默认摘要脱敏；原错误只供授权宿主显式检查。日志失败不能撤回已经接纳或确认的事实。
