# nasched

提供一次性延迟、固定频率、固定延迟、cron 与时间轮。导入 `nasa/nasched`；受管业务使用实例化 `Scheduler`，让所有触发共用外部 Runner 的有限容量。

## 运行架构与接入

`NewScheduler(runner, maximum)` 借用 Runner，并限制注册任务数量为 1..65536。先 `Register(name, key, schedule, task)`，再 `Start(activation)` 冻结计划；启动后不能增加任务。应用内传入 `app.Gate().Activation()`，独立运行可传 nil。

调度只决定何时尝试受理，执行顺序由 Runner 的 key 分区决定。任务应接受并传递 context，不启动游离的副作用任务。

`NewSchedulerWithRecorder(runner, maximum, recorder)` 为实际运行的任务记录独立内部跨度，并在回调 `context` 传播。跨度包含计划触发的毫秒时间，长度符合导出预算时还包含任务名称。容量拒绝、执行前取消的任务没有跨度。没有记录器时仍传播未采样的根。宿主在调度器真实排干后关闭借用的导出器。

`SchedulerOptions.Recorder` 接收 `RunEvent`，按同一任务 ID、节点和 `FireAtMS` 关联实际开始与结束。跳过的拍点只报告 `RunSkipped` 及有限原因。cron 的 ID 包含表达式和固定时区。事件不传递正文或错误文本，记录器须并发安全并及时返回。可用 `NewCompositeRecorder` 按固定顺序分发，每个观察者的 panic 独立隔离。

使用 `RegisterWithOptions` 时可设置 `TaskOptions.Timeout`。正值从正文实际开始计算，零值沿用原调度取消范围。期限到达会取消该次上下文。即使任务迟到返回成功，本次仍报告超时。分区次序、接纳容量和最终事件一直保留到正文真实退出。

## 调度语义

| 类型 | 配置 | 执行与过载 |
| --- | --- | --- |
| `OneShot` | `Delay >= 0` | 开放后延迟一次；受理失败不自动重试 |
| `FixedRate` | 正 `Period`、非负 `InitialDelay`、`MaxInFlight` | 按周期触发，错过的周期跳过；零并发值仍受 Runner 容量限制 |
| `FixedDelay` | 正 `Delay`、非负 `InitialDelay` | 实际执行完成后再等待；不重叠；受理失败后等一个 Delay |
| `Cron` | `Expr`、`Zone` | 六字段含秒，单任务最多一个已受理执行；错过不补跑，`-` 禁用 |

受管注册接受结构体的值，拒绝可变指针。Cron 空时区为 UTC，可使用 IANA 时区或支持的固定偏移；表达式不能再内嵌时区前缀。夏令时和月末触发由实际解析器决定，不能把本地 cron 直接当作共享持久调度协议。

```go
err := scheduler.Register("refresh", "catalog", nasched.FixedDelay{
    Delay:        time.Minute,
    InitialDelay: 5*time.Second,
}, refreshCatalog)
```

## 停机与观测

应用依赖顺序为资源 → Runner → Scheduler。`StopAdmission()` 停止触发并发出协作取消，`Wait(ctx)` 等待触发循环和已受理执行真正结束；`Shutdown(ctx)` 组合两者。等待超时后可继续等待，忽略取消的正文仍占 Runner 容量。Scheduler 不关闭借用的 Runner。

`Snapshot()` 返回有限注册集合的 OwnerID、TaskID、Submitting、Accepted、Rejected、Active、Completed、Failed。OwnerID 是当前进程中的调度实例身份，TaskID 是该实例的注册序号，配合 Name 关联具体计划。Submitting 表示已占用调度容量、尚未取得 Runner 提交结果的触发，此时正文可能已经开始。Submitting 与 Active 共用全局及单任务上限，提交期间不持调度门禁锁，停止仍保留这些触发直到提交、真实执行与结果观察结束。进程退出后这些身份、计数和调度状态不持久保留。

受管 Scheduler 借用 `nalog.For("nasched")`，以 `runtime=scheduler`、`owner_id`、`runner_owner_id`、`operation` 和固定 `task_id` 关联事件。创建、注册、启动、计划激活或禁用、停止准入、容量恢复和真实完成为 INFO；无效配置、注册拒绝、重复启动、调度容量拒绝、等待耗尽及 cron 无后续时刻为 WARN。固定故障类别限频，恢复和完成摘要保留抑制计数，不按任意输入名称创建日志状态，不输出原始名称、路由 key、表达式或异常正文。

任务执行失败与 Runner 准入拒绝由 [Runner](../napart/README.md) 记录，Scheduler 的 DEBUG 事件提供 `task_id` 与 `runner_task_id` 的受理、结果观察关联。慢结果日志仍占用调度容量；日志 I/O 不持调度锁，停止状态和协作取消先于停止日志。同步输出可能延长 API 返回；`Wait` 等待触发循环、结果观察和完成事件实际返回。一次性、禁用或不再有后续时刻的计划可自然结束，`work_complete` 中 `admission_stopped` 区分是否已请求停止，完成事件不代表借用的 Runner 已关闭。创建、启动、停止的 `state_sequence` 表示逻辑顺序，并发物理输出可能不同。

## 其它入口与边界

包级 `Register/Start/Shutdown` 是独立兼容入口，任务签名为 `func() error`，不接收运行时 context，也没有共享总容量。注册只接受配置值，cron 表达式与时区在 Start 时完整准备；失败候选不会提前运行其它任务。同次包级启动的 cron 使用相同 Zone；解析器保留自己的表达式扩展，不能据此宣称与受管 Scheduler 或持久调度协议的接受集合相同。`FixedRate.MaxInFlight=0` 与 cron 都允许重叠，调用方应自行限制注册规模和并发资源。

包级 Start 的父 context 取消或 Shutdown 都先撤销触发资格，再排干 cron、非 cron 循环、已受理正文与日志。Shutdown 在全局注册锁外等待，重复调用观察同一个执行域，没有等待期限；正文不能同步等待自身所属执行域 Shutdown。旧实例实际结束前 Start 拒绝重新启动，结束后可用原注册集合启动新实例；Reset 仅在没有活动或排干实例时清空集合。普通 panic 被隔离，正文 Goexit 会撤销整个兼容执行域，防止串行循环消失后仍宣称运行正常。

包级事件也走 `nalog.For("nasched")`，以 `runtime=legacy`、每次启动独立的 `owner_id` 和按注册顺序分配的 `task_id` 关联，不记录原始名称、表达式、错误、panic 或堆栈。失败按每个注册任务的固定类别限频，成功执行记录恢复及抑制数，关闭摘要保留未恢复计数。取消为 INFO、期限耗尽与容量拒绝为 WARN、业务失败与异常退出为 ERROR；cron 内部日志通过统一适配器进入 DEBUG 或有限 ERROR。真实并发名额包含正文后的日志输出，慢日志不持准入或注册锁。

`NewTimeWheel(tickDuration, bucketNum)` 创建独立时间轮，格点间隔必须为正，桶数为 1..65536。桶数不代表任务或并发容量，宿主仍须约束登记规模与回调资源。Start 只启动一次；Stop 永久撤销本实例的新登记和触发，清除待触发计时项，不能据 Stop 返回推断已分派回调结束。`Wait(ctx)` 可重复观察循环、已分派回调和日志的实际退出，等待取消不强制终止正文；停止后的实例不能重新 Start。

`AddTimer(delay, key, callback)` 替换同 key 尚未分派的计时项，负延迟按零处理；空回调或停止后的登记拒绝。`Cancel(key)` 仅取消待触发项，未命中保持静默。延迟以登记时刻计算最早触发时间，格点内不提前执行；负载、慢日志、启动等待及时间格点会增加延迟，不提供实时精度。回调一经分派便独立执行，Stop、Cancel 和同 key 替换都不撤回该正文。

时间轮 `Snapshot()` 提供 OwnerID、Started、Stopped、Queued、Active、Registered、Replaced、Canceled、Completed、Failed。Started 表示是否曾启动；Active 包含正文后的日志责任。所有事件经 `nalog.For("nasched")`，使用 `runtime=timewheel`、`owner_id`、有限 `operation`，回调终态另有本地 `task_id`；不输出 key 或原始 panic。生命周期 INFO，配置/输入/关闭拒绝和等待耗尽 WARN，panic、Goexit 和循环异常 ERROR；固定来源限频并在终态汇总抑制计数。成功回调后的 `healthy_callback` 只表示观察到后续正常执行，不证明先前失败的业务已恢复或重试。循环异常会先停止整个实例；单个回调异常被隔离并计为失败，不自动重放。

## Leader 任务

`NewSchedulerWithOptions` 接受 `DefaultLeader` 和按组登记的 `GroupLeaders`。可直接借用 `nadis.Leader.IsLeader` 作为本地资格检查。用 `RegisterLeader` 注册需要资格的任务，优先使用声明组的门禁，组缺席时使用默认门禁，两者均缺席则拒绝注册。普通 `Register` 的任务在各实例本地运行。

调度器在触发时和 Runner 即将执行正文时分别检查本地资格。跳过的拍点计入 `LeaderSkipped`。排队期间失权时，Runner 归还该次已受理的容量并交付终态，业务正文和跨度不开始。领导观察只证明检查时刻的本地资格，跨副本同拍去重、崩溃恢复和排他写由持久数据面负责。

`FireLog` 定义共享的任务触发认领接口。[Redis 适配器](redis/README.md) 可以读取已有的认领时刻，并以一次原子操作登记原名义触发。

将共享账本传给 `SchedulerOptions.FireLog`，给 leader cron 设置 `TaskOptions.Misfire: MisfireClaimOnly`，使各节点认领同一名义时刻。任务取得执行容量、本地领导资格和持久成功回执后才进入正文。回执未知或已经被认领时跳过。等待认领期间停止或失去本地资格时，已写入的记录保留。该策略仅处理正常触发。

`MisfireFireOnce` 也对正常触发认领，并低频巡检最近已经到达的一个名义拍点。巡检从两分钟窗口向过去扩展，最多查 1830 天。它先用 `LastFire` 核对原位置，再以最近拍点减去时钟容差作为原子认领界线。读取失败时保留原状态，下一轮重新核对。默认每三十秒巡检，容差五秒，可在 `SchedulerOptions` 调整。正常和补偿共用业务容量、顺序和持久账本。

[完整运行示例](../docs/quickstart.md) · [应用阶段](../napp/README.md)
