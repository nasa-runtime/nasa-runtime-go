# 应用生命周期、配置来源与受管本地任务

`napp` 让应用在所有必要组件准备完成后统一开放业务，并让执行责任真正结束后再关闭依赖。与 `nabudget`、`napart.Runner` 和 `nasched.Scheduler` 组合，可构建有界排队、可观察结果和可重复等待关闭的本地任务链。

`FileConfigSource` 为应用固定启动时的文件来源和控制字段，后续候选使用同一环境与读取权限。来源合同改变时要求重启，完整候选交给宿主准备和应用资源。`ConfigStore` 原子发布完整期望视图，业务可以固定同一份配置与目标状态，并通过有界订阅观察最新值。

通过 `Component` 显式装配资源、Runner 和 Scheduler。Redis、SQL 等资源在 Prepare 中创建并探测，在 Close 中关闭；一次性延迟、固定频率、固定延迟和 cron 任务共用 Runner 的有限执行容量。

## 应用阶段

`New` 复制并冻结组件计划，拒绝重复名称、缺失依赖及依赖环，不执行外部 I/O。每个 `Application` 只启动一次；再次运行需要创建新的应用实例。

1. 按依赖顺序执行全部 `Prepare`，取得资源并完成初始化校验。
2. 执行全部 `Start`。可以启动控制循环，但业务执行必须经过同一个 `Gate`；调度循环等待 `Gate.Activation()`。
3. 全部成功后一次性开放 `Gate`。任何启动失败都会保持业务关闭，逆序回收已经进入 Prepare 的组件，包括部分初始化失败的组件。
4. 关闭时首先撤销共享 Gate，再逆序调用全部 `StopAdmission`、全部 `Drain`，最后按反向依赖顺序调用 `Close`。

`Prepare`/`Start` 使用总启动 context，它会在启动返回时取消，不能作为后台工作永久 context。`StopAdmission` 必须短暂且非阻塞。`Drain` 只有在真实工作结束后才能返回 nil；后台收尾独立于等待者期限，`Shutdown(ctx)` 的 ctx 限制本次观察。正文不响应取消时，报告保留 Pending，依赖不会提前关闭。

生命周期回调必须正常返回，不能调用 `runtime.Goexit`；panic 转为阶段错误。关闭回调应可重复执行，以收敛部分关闭后的失败。`Drain` 或 `Close` 返回错误时保留尚未关闭的依赖，再次 `Shutdown` 可重试收尾；已经确认关闭的组件不会再次 Close。后续成功不会清空历史失败或计数。

每个应用最多保留 `FailureHistoryLimit = 64` 条独立失败引用：首条始终保留，其余位置保存最近的失败，重复失败也按发生次数计数。Report.Err 是本次观察的独立集合，Report.Failures 和 Report.DroppedFailures 分别给出累计失败和已省略的中间记录数，计数在 uint64 上限饱和。发生省略时，错误集合包含 `ErrFailureHistoryTruncated`；此时 `errors.Is` 未命中不能证明某个历史失败从未发生。保留的原始错误仍支持 `errors.Is/As`，成功收尾也不会移除截断标记。容量限制针对框架持有的错误引用，不限制调用方单个错误自行持有的对象图或正文大小。

关键后台任务使用 `Application.Fail(err)` 撤销业务资格并触发收尾；它不等待自身退出，避免报告失败的任务等待自己。普通下游业务失败不应直接等同于应用关键 owner 失效。

## 生命周期日志

应用通过统一 nalog 入口记录关键阶段，宿主应先配置日志，并在应用收尾之后关闭日志资源。每个 Application 的 `Report.OwnerID` 是进程内实例身份；日志带 `component=napp`、`owner_id`、稳定 `operation` 和组件 `source`，同名组件的新实例不会混为同一 owner。

启动、全部准备成功后的准入开放、准入撤销、组件阶段完成和实际关闭完成使用 INFO。非法计划、重复启动、关闭观察超时和失败历史截断使用 WARN。Prepare/Start/StopAdmission/Drain/Close 的回调失败或 panic，以及关键后台 owner 失败使用 ERROR。日志只记录有限原因分类，保留范围内的原始错误通过返回值与 Report.Err 交给调用者，不自动输出原始错误或 panic 正文。

准入状态在日志 I/O 之前改变，`state_sequence` 记录本实例门禁的变化顺序；准备作用域也在阶段完成日志前冻结。关闭超时包含当前 Pending 数量，不表示依赖已经释放。成功排干后记录结束，并汇总等待期间被抑制的重复次数；关闭阶段错误恢复后仍保留历史错误。

同一组件阶段、关键故障、关闭等待和历史截断分别使用固定限频状态。重复失败默认 30 秒内不重复刷屏，恢复时包含 Suppressed 和实例内事件序号；最终关闭还汇总关键故障/历史截断的剩余抑制次数与失败/省略计数。历史截断不会因后续阶段成功而报告恢复。观测状态只与冻结的组件计划成比例，不按历史请求或任务键增长。普通阶段成功只记录首次，重试中的恢复单独记录。

## 命名资源

资源通过 `Provide[T](scope, name, value)` 在 Prepare 中登记，消费者通过 `Lookup[T](scope, owner, name)` 取得固定句柄。只能访问自身或显式声明的直接依赖，缺失及类型不符都会拒绝，不回退到其它同名资源。登记与查找必须使用同一个 `T`，不能将登记的小接口扩大为带 Close 的具体类型；`T` 应选择只包含业务方法的小接口，关闭权限保留给资源组件。

名称必须是非空且无首尾空白、ASCII 控制字符的 UTF-8 字符串，最多 `MaxResourceNameBytes = 256` 字节；nil 或 typed nil 资源值不能登记，普通数值零值合法。每组件最多 `MaxResourcesPerComponent = 1024` 个资源，全应用最多 `MaxApplicationResources = 16384` 个资源。限制针对登记引用与名称，不估算 client 自身的内存、连接或后台工作；底层预算仍由资源 owner 负责。登记失败不接管传入资源，调用方负责释放候选。`ErrResourceInvalid`、`ErrResourceExists`、`ErrResourceCapacity` 和 `ErrResourceRegistrationClosed` 区分非法声明、重名、容量与阶段关闭；Lookup 使用 `ErrResourceDependency`、`ErrResourceMissing`、`ErrResourceType` 或退役的 `ErrClosed`，不在错误文本中携带原始名称。

`Handle.Use(ctx, action)` 在整个同步回调及结果日志期间保留资源责任。组件真实排干后，框架撤销新借用、等待已有 Use 结束，再调用 Close。空 context 或 action 返回 `ErrResourceUseInvalid`；进入前已取消不执行正文。原业务 error、panic 和 Goexit 保持返回或退出语义，后两者也会归还真实借用责任；这不改变组件生命周期回调禁止 Goexit 的要求。旧句柄不会指向新一代同名资源，退役后稳定返回 `ErrClosed`。

资源句柄不授予业务准入；新任务仍通过 Gate，已受理任务可以在排干期间继续使用依赖。回调不得保存原始 client、启动未接管的后台借用、自行 Close，或同步等待包含自身借用的关闭完成；Go 类型系统不能阻止调用方主动泄漏回调参数。

`Handle.Identity()` 返回进程内 ApplicationID、ComponentID、ResourceID，可分别关联日志的 owner_id、resource_owner_id、resource_id；它不授予业务权限。登记、退役和真实借用排干 INFO；容量、登记关闭、退役拒绝及期限 WARN；非法声明、依赖/类型/缺失和执行失败 ERROR；正常取消 INFO。每个固定组件 owner 只有 15 类故障状态，不按失败输入建立历史表；后续健康操作 INFO 只表示该 owner 内一次操作成功，不表示历史业务已补偿。事件不输出资源名称、值、原始错误或 panic。状态撤权先于日志，日志不持作用域、目录或资源锁；同步日志阻塞时调用仍有真实责任。

## 执行、调度与容量

`nabudget.New(capacity)` 建立正的固定容量，`TryAcquire` 满载立即拒绝。许可在真实工作结束后 Release，值副本共享一次释放状态。Close 仅停止新许可，Wait 可以在取消后重新调用。

`nabudget.NewRequest(parent, total)` 冻结请求的总 deadline。`Child` 只能缩短期限，继承父取消，取消子预算不取消父预算；`OperationTimeout` 取局部上限和总剩余时间的较小值。排队、重试、退避、网络和响应正文应传递同一个预算 Context；这些接口不承诺强制终止忽略 context 的驱动或函数。

`napart.NewRunner` 创建固定 worker 和总容量。`TrySubmit` 将排队与运行合计计费，同分区按成功受理顺序串行；不同 key 可能落到同一分区。没有内部等待提交队列。`Submission.Wait` 的 context 只影响观察，`Outcome.Err` 才是业务结果。排队时取消的任务在出队时形成未执行终态，容量在此之前仍保留。任务 panic 形成可观察失败；worker 非正常退出会停止新受理，并明确结束无人执行的队列责任。

`nasched.NewScheduler` 接受一个外部 Runner 和有限的任务注册容量。它不关闭 Runner；应用依赖顺序应为资源、Runner、Scheduler。注册完成后不可修改计划：

| 调度 | 首次与后续触发 | 过载处理 |
| --- | --- | --- |
| OneShot | 开放后等待 Delay，仅触发一次 | 拒绝记账，不自动重试 |
| FixedRate | 开放后等待 InitialDelay，之后按固定周期推进 | 跳过错过的周期；受 MaxInFlight 和 Runner 总容量约束，零 MaxInFlight 仍受总容量约束 |
| FixedDelay | 开放后等待 InitialDelay，真实完成后再等 Delay | 不重叠；受理被拒后等待一个 Delay 再尝试 |
| Cron | 按指定时区的六字段表达式计算下一时刻；空时区为 UTC，`-` 禁用 | 单任务最多一个已受理执行，拒绝和错过的触发不补跑 |

受管 Register 接受调度结构体的值形式，拒绝可变指针。Cron 表达式不接受内嵌时区前缀，时区统一由 Zone 指定。每个 Scheduler 的已受理执行与尚未收尾的结果观察合计不超过 Runner 总容量；这不增加共享 Runner 的执行容量。任务停止会收到协作取消，但不响应取消的正文仍保留 Runner 容量。`Snapshot` 提供有限任务集合的 Accepted、Rejected、Active、Completed、Failed；这些是进程内事实，不是持久账本。

旧 `napart.Executor` 与包级 `nasched.Register/Start` 继续保留原接口。需要上述生命周期和受理凭据时使用实例化入口，不应从旧入口的同名能力推导这些保证。

## 冻结文件配置来源

先用 [naml](../naml/README.md) 构造 `FileConfigLoader`，固定借入的 `os.Root`、主文件、profile、环境快照、imports 权限和各阶段容量，再建立应用的来源实例：

```go
source, initial, err := napp.NewFileConfigSource(ctx, loader)
if err != nil {
    return err
}
// initial.Config() 提供完整值、来源指纹及观察计划，宿主显式准备资源。
if err := source.Revalidate(ctx, initial); err != nil {
    return err
}

candidate, err := source.Load(ctx)
if err != nil {
    return err
}
// 候选绑定和资源准备完成后、进入应用发布锁之前，再检查来源证据。
if err := source.Revalidate(ctx, candidate); err != nil {
    return err
}
```

构造先读取主文件及活动 profile，只选择已经声明的 `yml`、`nacos`、`secret_providers` 及其依赖，冻结求值后的控制树和有序 imports，再完成同次引导证据的完整装配。任何失败都不交付来源实例或初始候选。后续 Load 重新读取引导并比较两份合同，全部相同才允许 Finish 读取导入正文；合法声明改变返回 `ErrConfigSourceRestartRequired`，无效声明或读取失败保留 naml 错误。拒绝不会改变启动合同，下次仍沿原合同判断。

比较保留缺失与显式 null、整数与浮点、数组顺序和声明位置；对象键顺序不影响相等，非负有符号/无符号整数等值，浮点正负零等值。表达式写法或依赖可以变化，但求值后的控制字段必须相同。环境字符串的字面量身份保留，不因比较再次求值。全部控制段都冻结，包括当前未使用的字段；本入口没有 Nacos 或密钥 provider 适配器，也不自动识别禁用 provider 的专属凭据。需要字面量保护时，宿主在 loader 的受信 Hints 中显式声明。

每次从新来源重新装配，删除字段、可选文件或通配命中不会保留旧值。固定通配规则内的命中变化和可选 profile 候选变化仍按 naml 的缺失、歧义与预算合同处理；新路径规则、模式和信任材料不能通过 Load 获得权限。同值文件变化可以改变 `Config().SourceFingerprint()`，与业务值身份分开。候选不可变，显式 getter 返回的容器副本不会改变来源合同。

`FileConfigCandidate` 私有关联来源实例。Revalidate 拒绝 nil、未初始化及跨实例候选，即使两个来源共享同一 loader；完整复验成功也不构成文件系统事务。资源准备后应在发布锁外复验，再由应用的发布门禁处理停止和并发资格。`Config()` 可交给 `naml.FileWatcher.Reconcile` 更新观察基线；观察确认、候选接受和组件应用是不同动作，FileConfigSource 不自动完成其中任何发布。

每轮沿 loader 的输入、解析、选择、完整求值与来源预算，控制树比较在各节点检查取消，不重新执行表达式。实例保留固定 loader、启动控制树、声明列表和最近一次来源观察摘要，没有候选历史、定时器或内部工作队列。可并发调用，但各调用预算独立，宿主需约束总并发；真实文件读取和同步日志返回前仍占有调用责任，panic/Goexit 保持原语义并执行已有句柄清理。借入根由宿主在所有调用和 watcher 真正结束后关闭。

来源启动、完整候选、复验成功和恢复记录 INFO；控制变化、容量或期限记录 WARN；读取、结构及异常退出记录 ERROR，正常取消 INFO。日志使用 `component=napp`、独立 `owner_id` 和固定 `config_source_start/load/revalidate` 操作，每阶段只有8类故障门禁，不按路径或输入增长。事件不输出路径、环境名称、正文、凭据、摘要或原始错误，正常返回的原始错误仍交给调用者。日志成功仅表示该阶段完整结束。

## 来源观察序号

`source.Observation()` 返回 `ConfigObservation` 副本：OwnerID 关联来源实例，Revision 关联已受理来源身份，Resolve 和 Watch 提供安全规模。初始完整候选的 Revision 为1；nil 或未初始化来源返回零报告。Load 和普通 Revalidate 不改变这个记录，失败也不覆盖最近成功事实。

```go
expected := source.Observation().Revision
candidate, err := source.Load(ctx)
if err != nil {
    return err
}
observation, sourceChanged, err := source.AcceptObservation(ctx, candidate, expected)
if err != nil {
    return err
}
_ = observation
_ = sourceChanged
```

AcceptObservation 先检查候选属于同一实例及期望序号仍有效，在锁外完整复验来源，最后在控制锁内重新比较序号并接受记录。已知过期轮次在读取前返回 `ErrConfigObservationStale`；读取期间其它轮次推进后也返回此错误。调用者应重新观察并重扫，不能把旧序号当作强制覆盖许可。无文件系统事务保证，读取完成后仍可能发生新变化，持续观察由 watcher 和宿主协调。

来源指纹不同才递增 Revision，即使最终业务值相同；来源身份相同则保留序号并返回 `sourceChanged=false`。达到 uint64 上限后，相同身份仍可确认，不同身份返回 `ErrConfigObservationExhausted`，保留旧记录，必须创建新来源实例；序号不回绕。它不代表业务配置版本、组件实际应用版本、watcher 已切换或通知已确认，宿主继续独立管理这些事实。

实际复验、取消和异常退出发生在提交之前时不更新记录。复验结束并通过取消检查后进入同步提交，之后的取消不回滚观察；同次日志使用实际提交序号，即使更晚轮次已推进。状态先于日志生效，控制锁不跨来源读取或日志 I/O；日志阻塞时 Observation 和其它受理仍能继续，原调用仍等待输出完成。该受理入口应在应用发布锁外使用，宿主负责应用关闭准入和业务发布资格。

观察接受与恢复使用 INFO，过期序号和序号耗尽使用 WARN，其它错误沿来源失败分类。观察受理单独保留10类固定故障门禁，事件带 `observation_revision` 和 `changed`，不输出来源摘要或配置材料。最近报告只有规模和序号，不保留候选正文、观察历史或额外根句柄。

## 固定业务配置视图

`ConfigSnapshot` 关联一个正的期望版本与 `naml.Resolution` 的完整不可变值；`ConfigView` 再将目标应用状态与该快照整批冻结。业务操作先取得一个 view，再从同一个 `view.Snapshot()` 读取或绑定字段，后续构造的新视图不会改变旧值和旧状态。

```go
snapshot, err := napp.NewConfigSnapshot(1, candidate.Config().Resolution())
if err != nil {
    return err
}
binder, err := naml.NewBinder(naml.BindOptions{})
if err != nil {
    return err
}
var settings map[string]any
if _, err := snapshot.Bind(ctx, binder, &settings); err != nil {
    return err
}
view, err := napp.NewConfigView(snapshot, nil)
if err != nil {
    return err
}
_ = view
```

构造快照不重新求值、读取来源、脱敏或安装资源。宿主负责在构造前完成来源合同、适用的结构校验和敏感材料边界，并在真正发布时管理版本递增；构造器本身允许独立创建相同或更小的正版本。快照只保留 Resolution，不持有 FileConfig、根句柄或全局更新入口。`Tree()` 返回容器副本，正文可能敏感；默认格式化与结构化日志只显示版本和规模。

`Lookup(ctx, path)` 只复制同一快照中的选定子树，沿用 naml 的严格字段与数组路径；空串表示根，最多4096字节和128段，不把 `/` 当作分隔符。存在的 null 与缺失分别返回 `nil, true, nil` 和 `nil, false, nil`。完整路径在遍历前校验，路径、逐节点复制和交付前均有取消边界。

`BindSection(ctx, "log", binder, &settings)` 使用显式复用的 naml Binder，仅对所选段执行独立输入与目标预算。缺失返回 `ErrConfigSectionMissing` 并保留原目标；显式 null 由目标类型判断是否接受，未知字段沿 Binder 策略处理。`Bind(ctx, binder, &settings)` 等价于绑定空路径的完整树。

绑定保留 Binder 的输入、目标存储、未知字段、取消及异常退出合同，全部成功才替换目标，表达式字面量不会再次执行。先复制选定子树，再交给绑定器冻结和构造，两个阶段的内存成本分别存在；子树复制仍受原 Resolution 的规模限制，没有并发总 RSS 保证。成功绑定不等于资源应用，旧快照绑定也不会悄悄读取较新配置。读取与绑定分别保留有限失败及恢复事件，正常可选缺失不会清除必需段绑定失败；不输出字段路径或材料，日志真实结束前调用仍有责任。

目标状态由宿主按实际结果提供：

| 状态 | AppliedVersion |
| --- | --- |
| `ReloadApplied` | 必须等于本视图的期望版本，只能在实际安装成功或宿主确认无需变化时记录 |
| `ReloadApplyFailed` | 保留最后成功版本，0 表示从未成功 |
| `ReloadRestartRequired` | 保留最后成功版本，等待宿主重启策略 |

任何目标的 AppliedVersion 都不能大于期望版本。`Statuses()` 返回独立映射，`Status(name)` 返回状态副本及是否存在；缺失目标没有成功结论。状态构造不执行安装、回滚、重试或重启，也不验证宿主声称的运行态。无关更新或同值轮询不能据此把失败状态改为成功，发布方必须保留真实历史和最后成功版本。

状态表最多 `MaxReloadTargets`（1024）个目标，名称最多 `MaxReloadTargetBytes`（256）个 UTF-8 字节，不能为空、含首尾空白或 ASCII 控制字符。全部检查成功才交付视图，未知状态、版本不一致或超限整体拒绝。状态表构造期间宿主不得修改输入，返回后修改原表或 getter 副本不影响视图。当前状态值只含有限状态和版本，不接收任意错误正文。

快照与视图准备、固定门禁恢复记录 INFO，目标容量拒绝 WARN，非法快照或状态 ERROR；这些是材料构造事件，不是组件应用事件。日志不输出目标名称或配置值。ConfigStore 可提供当前视图与更新提示，密钥 generation 和自动组件安装仍需单独的应用协调。

## 原子视图发布与最新值订阅

```go
store, err := napp.NewConfigStore(initialView, napp.ConfigStoreOptions{
    Subscribers: 64,
})
if err != nil {
    return err
}
defer store.Close()
subscription, err := store.Subscribe()
if err != nil {
    return err
}
defer subscription.Close()

// 一次业务操作持有同一视图，不在不同字段之间重新加载全局值。
view := store.Load()
_ = view
// 发布方先完成来源、结构、资源准备和应用资格，nextView 的版本须恰为当前版本加1。
if err := store.Publish(ctx, view.Snapshot().Version(), nextView); err != nil {
    return err
}
```

ConfigStore 保留初始正版本，每次 Publish 要求 `next.Version == expected+1`，并在同一控制锁下复核当前版本仍为 expected。过期返回 `ErrConfigVersionStale`，无效或跳号返回 `ErrConfigStoreInvalid`，expected 达到 uint64 上限返回 `ErrConfigVersionExhausted`；任何拒绝不替换视图。不自行比较值指纹，同值是否跳过发布由宿主决定。这个原语只交换已经准备好的视图，不执行来源读取、资源安装或补偿，也不认证宿主提供的组件应用状态。

Load 通过原子槽取得完整不可变视图，不持发布锁；持有旧 view 后不会随下一次发布改变。发布先替换读取槽，再更新全部订阅的最新值并发出非阻塞提示。Subscribe 与发布共用门禁，新订阅的初值不会落后于创建时已提交的读取槽；已有订阅与全局槽是两个读取入口，发布进行中它们可能短暂处于前后两个版本，不能将独立读取拼成同一业务快照。

`ConfigStoreOptions.Subscribers` 默认为64，最多 `MaxConfigSubscribers`（4096），负值或超过上限拒绝。每个订阅只保存最新视图、容量1的 Wake 提示和 Done 通道，没有后台 goroutine 或逐版本队列；满载返回 `ErrConfigSubscriptionCapacity`。订阅序号不复用，达到 uint64 上限后返回 `ErrConfigSubscriptionExhausted`，需要新实例。容量只限制实例持有的订阅，不限制业务自行长期保存的旧视图，也不是总 RSS 限额。

订阅创建后先 `subscription.Load()` 读取初值，Wake 初始为空。收到 Wake 后重新 Load；慢消费者可跳过中间版本，提示不代表逐版本记录、消息确认或资源应用。Wake 永不关闭；循环使用 Done 或宿主 context 退出。`subscription.Close()` 在目录锁内释放名额、关闭 Done，并保留最后视图；后续发布不会再更新它。

`store.Close()` 幂等关闭新发布与新订阅，结束全部已有订阅的 Done，并释放目录引用。关闭后 Load 仍提供最后视图，Publish/Subscribe 返回 `ErrConfigStoreClosed`；关闭不是消费者正文退出或应用资源排干的证明。Close 与发布在同一门禁上排序，关闭先成立时迟到发布不会生效。若发布先提交，随后取消或关闭不撤销已提交事实。

Publish 在进入同步提交前检查 ctx，此后的取消不把完整状态交换变成失败。视图、通知和关闭资格都先于日志生效，日志不持发布锁；日志阻塞时 Load、Subscribe、Close 及其它合法发布仍可继续，原调用等待自身输出真正返回。Close 不等待其它调用已经开始的日志。Publish 和 Close 都可能同步输出，因此不能直接作为要求非阻塞的 `Gate.Admit` 或 `StopAdmission` 回调；它们尚未与 Application 的准入自动连接。

准备、发布、订阅及通知资格关闭使用 INFO；过期版本、关闭、容量与序号耗尽 WARN；非法请求或异常退出 ERROR，正常取消 INFO、期限 WARN。发布和订阅各只有8类固定故障门禁，恢复保留抑制计数。日志只含实例、版本、订阅序号与规模，不展开视图、目标名称或配置材料，迟到输出保持本次实际提交的版本。

## 已准备目标的同步安装与发布

`store.ApplyPrepared(ctx, application.Gate(), expected, snapshot, updates)` 把短暂的资源安装与对应视图发布放进真实共享应用门禁。来源复验、结构校验、秘密准备和资源创建须由宿主先在锁外完成；本入口不加载来源或自动调用准备器。宿主始终传入所属应用的同一 Gate，不以独立 Gate 替代业务准入。

每个 `ConfigTargetUpdate` 提供 Target、State 和可选的 `PreparedConfigApply`。批次必须恰好覆盖当前视图的全部目标，无缺项、重复项或新目标，最多1024项；非法声明、带类型的 nil 候选、未开放或已关闭门禁、过期版本及取消都在安装前拒绝。snapshot 的版本必须恰为 expected 加1，版本耗尽不回绕。

| 准备结论 | 同步发布行为 |
| --- | --- |
| `ReloadApplied`，Prepared 非 nil | 按声明顺序调用 Install；成功推进最后成功版本，普通错误记 ApplyFailed 并保留该目标原成功版本 |
| `ReloadApplied`，Prepared 为 nil | 宿主已经确认当前运行态满足候选，无需安装，推进该目标成功版本 |
| `ReloadApplyFailed`，Prepared 为 nil | 准备未成功，保留最后成功版本 |
| `ReloadRestartRequired`，Prepared 为 nil | 需要重启，保留最后成功版本 |

不能仅因无关配置更新就用“无需安装”清除历史失败或重启要求。ApplyPrepared 不自行判断值是否相同、依赖材料是否变化或原运行态是否满足候选，这些准备结论由宿主提供。目标不存在于当前视图时拒绝，不默认赋予成功历史。

门禁顺序为应用排他准入、配置发布锁、再次检查版本和取消信号、逐项安装、发布完整状态视图、更新订阅提示。等待门禁时发生的取消会在安装前拒绝；进入同步安装后不再响应本次取消，避免只完成部分状态发布。新 `Gate.Admit` 受理不能穿过安装窗口，已受理业务仍须持有自己的资源代际；单独 Load 与外部资源读取不是跨资源事务。

`Install()` 必须短时、同步，不执行文件/网络 I/O、日志、等待、回收或重入 Gate/ConfigStore；普通错误必须保持该目标旧运行态。其它目标仍继续安装，最后整份期望快照和真实目标状态一起发布。返回的 ConfigApplyReport 包含期望 Version、Applied、Failed、RestartRequired 和实际 Installed 数；部分目标拒绝时返回 nil error，宿主应检查报告和同次视图，不把整批发布等同于全部生效。

panic 或 Goexit 保持原控制流，但先永久关闭应用业务准入和该 ConfigStore，结束全部订阅 Done，再在锁外记录 ERROR。此时旧视图只保留为历史，先前已成功安装的目标可能已经改变，不能声称整批回滚；宿主必须继续其关闭和故障处置流程。已受理业务不会被强制终止。

候选对象始终由宿主持有，ApplyPrepared 不接管旧资源或未安装材料的关闭权，也不自动把本次调用登记为 Application 的 Drain 责任。宿主须在组件 Drain 中等待相关调用及资源真实退出，在调用之外完成释放或继续保留尚未退出的 owner；日志真实结束前调用仍未返回。`nalog.LogManager.Apply` 包含准备、排干与同步输出，不能直接包装成这个 Install 回调。该接口也不能从已持有 Gate 的回调中调用。

安装结果、资格拒绝、目标失败和重启要求均使用固定有限日志门禁；日志不持上述控制锁，不记录目标名称、配置正文或安装错误原文。成功批次 INFO，目标失败 ERROR、重启要求 WARN；异常保护先于输出，日志阻塞不延长业务开放窗口。ConfigStore 的底层 Publish 仍只交换视图，不承担安装或应用门禁，使用资源安装时应由同一个宿主统一调用 ApplyPrepared。

## 能力边界

这些组件不提供持久任务、跨实例唯一执行、RedisJob 共享账本、Saga、跨数据源事务或自动运行中资源重载。FileConfigSource 提供来源候选门禁，ConfigView 固定期望值与目标状态，ConfigStore 提供原子视图交换及已准备目标的同步安装发布。自动准备、来源驱动、同值去重、各目标有效材料跟踪、资源回收和命名连接集合冻结仍由宿主管理。本地 cron 使用当前 Go 实现的语义，不据此声明 Java/Rust/Go 的 RedisJob cron 完全互通。

`hystrix` 的通用与 HTTP 限时路径在正文真实退出后才归还并发额度。超时响应不证明外部效果未发生；它没有完整应用 owner 或断路器状态机。没有业务超时时，同步执行仍依赖正文响应传入 context。限时 HTTP 路径缓冲响应，不适用于流式输出，输出大小还需由业务入口限制。

## 接入与配置来源

导入 `nasa/napp`，当前模块以源码替换接入，见 [快速开始](../docs/quickstart.md)。配置通过本组件的 Go 构造参数和宿主依赖显式注入，不自动读取 Rust 的统一 YAML。

[组件索引](../README.md) · [架构](../docs/architecture.md) · [运维](../docs/operations.md)
