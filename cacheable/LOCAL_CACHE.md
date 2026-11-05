# 纯本地类型化缓存

`LocalCache` 是应用显式拥有的 Ristretto 缓存。它不依赖 Redis、不安装全局 L1，全部场景共享存储、调用与回源容量。场景注册固定 Go 值类型和硬过期时间；同名合同冲突在注册时返回错误。使用者取得 `LocalScene[T]`，资源关闭权限保留给 owner。

## 创建与使用

```go
// cacheUser 业务作用：在独立本地缓存中演示类型注册、读取与资源收尾。
// 参数说明：
// - ctx：调用过程的准入和交付预算。
// 返回：操作失败或关闭超时返回错误，成功时输出命中的用户编号。
func cacheUser(ctx context.Context) (err error) {
	type User struct {
		ID int
	}
	owner, err := cacheable.NewLocalCache(cacheable.DefaultLocalCacheConfig())
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err = errors.Join(err, owner.Close(closeCtx))
	}()
	users, err := cacheable.RegisterLocalScene[User](owner, "users", cacheable.LocalSceneConfig{
		ExpireAfter: time.Minute,
	})
	if err != nil {
		return err
	}
	if _, err := users.Put(ctx, "user:42", User{ID: 42}, true); err != nil {
		return err
	}
	result, err := users.Get(ctx, "user:42")
	if err != nil {
		return err
	}
	if result.Cached && result.Found {
		fmt.Println(result.Value.ID)
	}
	return nil
}
```

片段使用 `context`、`errors`、`fmt`、`time` 和 `nasa/cacheable`。服务中的长期 owner 应登记到宿主生命周期，关闭等待超时后继续保留尚未结束操作所依赖的资源。

场景名是 1..128 字节有效 UTF-8 原文，不执行 trim 或归一化；同名相同 Go 类型与 TTL 会复用注册，任一不同返回 `ErrLocalContract`。注册表满时返回 `ErrLocalSceneFull`，名称应来自有限配置，不能直接使用任意请求参数。

入口提供手动 `Put`、硬过期 `Get`、有界共享 `GetOrLoad`、软刷新 `GetRefresh`、按 key `Remove` 和整场景 `Clear`。Get 只读取，GetOrLoad 在缺失或硬过期时回源，GetRefresh 另在软刷新窗口触发加载。全局 `Cached[T]` 的两层读取及刷新使用另一套存储，不能将两个入口混用为同一个 scene owner。

## 共享加载

`scene.GetOrLoad(ctx, key, loader)` 返回 `(value, found, error)`，loader 签名为 `func(context.Context) (T, bool, error)`。未命中时，同一 owner、场景代际与 key 合并一次回源。全部调用者必须对同一身份使用相同的数据与授权语义；不同租户或权限视图应使用不同缓存身份。

loader 使用 owner 的固定 LoadTimeout，不继承首个调用者的 context 值或期限。调用者 context 只控制自己的等待和结果交付；即使全部等待者取消，实际 loader、其 defer、编码及回填仍计入 Loading。共享期限到达后等待可以结束，但同一单飞项保留到真实执行退出，不能借取消重新取得额度。

缓存命中不占回源额度。缺失时，已有单飞可继续加入；不同身份达到 MaxLoads 后立即返回 `ErrLocalLoadFull`。所有等待者同时计入 MaxOperations，超限返回 `ErrLocalFull`。loader 不能捕获请求事务或派生无人接管的工作，返回值在共享编码完成前必须保持稳定。需要业务参数时显式捕获稳定数据，不能期待调用者 context 值自动进入共享回源。

共享回源会把业务值编码一次，再为每个等待者独立解码。found=false 表示业务明确缺失，零值可配合 found=true；错误不缓存。Ristretto 没有保留回填项时，当前等待者仍可以收到成功的加载结果，未来请求可能再次回源。

loader 或共享编码过程中的 panic 和 Goexit 分别转换为 `ErrLocalLoadPanic`、`ErrLocalLoadExited`，不包含原始 panic 正文，不自动重放。共享期限已耗尽或 owner 已关闭时，不发起新的业务回调或新的回填；已经发布的条目不因等待超时自动撤回。

## 软刷新与失败退避

场景配置 `RefreshAfter=0, RetryAfter=0` 时关闭软刷新，此时调用 GetRefresh 返回 ErrLocalConfig。启用时必须满足 `0 < RefreshAfter < ExpireAfter`，并设置 `0 < RetryAfter <= ExpireAfter`。这两个参数同样属于场景注册合同，不能在相同名称下静默更换。

`GetRefresh(ctx, key, syncReload, loader)` 返回 `(value, found, error)`，按以下状态运行：

| 读取时的状态 | 行为 |
| --- | --- |
| 新鲜窗口 | 返回当前值，不执行 loader |
| 刷新窗口且无在途加载 | 取得共享回源额度后触发一次刷新 |
| `syncReload=true` 且当前调用取得刷新权 | 等待新值；失败时仅可回退到仍有效的原条目 |
| `syncReload=false` 且取得刷新权 | 立即返回旧值，owner 继续执行刷新 |
| 已有同身份加载或尚在退避 | 返回未硬过期的旧值，不再启动刷新 |
| 缺失或硬过期 | 等待已有共享执行或发起缺失回源，失败向调用方返回 |

同步模式只让取得刷新权的调用等待，其它仍处于刷新窗口的读取者直接返回旧值。当前调用取消只退出自己的等待。硬过期时不会因为“有刷新正在进行”就继续提供旧值，而是加入同一个实际加载；已到共享期限但仍未退出的加载也不能被第二个 loader 替换。

刷新失败只设置该旧条目的下一次尝试时间，硬过期点保持不动。容量满也使用独立退避并返回尚可用的旧值，不增加无界后台队列。后续读取才可能触发下一次尝试，没有轮询或定时重试任务。新手动值不会继承旧刷新失败的退避。

同步刷新等待可能跨越硬过期或显式失效。回退前再次检查 owner、场景代际、原条目身份和硬过期资格；原条目已失效、被替换、过期或 owner 已关闭时，返回加载错误，不交付捕获的旧值。已经开始解码的读取仍按准入时取得的值完成，这不是端到端最大响应数据年龄保证。

`RefreshStarted` 计实际取得额度的软刷新，`RefreshSucceeded`、`RefreshFailed` 在共享执行真实结束后计数；共享等待先超时不提前增加终态计数。`RefreshRejected` 计达到回源容量而未启动的刷新，退避期间的读取不重复增加。缺失加载不计入软刷新计数，失败原因可以由同步调用的 loader 记录脱敏分类。

## 缺失与值所有权

| 结果 | 意义 |
| --- | --- |
| `Cached=false` | 没有可用条目，可能未写入、被淘汰、过期或已清空 |
| `Cached=true, Found=false` | 已缓存业务明确缺失；Value 为 T 的零值 |
| `Cached=true, Found=true` | 已缓存业务值，零数值、空字符串和 nil 都可以是该值 |

`Put(..., found=false)` 忽略传入 value，保存独立的缺失哨兵。found=true 时用 `encoding/json` 编码，内部保留字节；每次命中使用独立输入副本重新解码。普通 map、slice 和包含引用的结构体不与缓存共享可修改存储。调用者必须保证编码期间输入稳定。

这是 JSON 值合同，不是任意 Go 对象的逐位复制：未导出字段、接口中的具体类型、时间内部状态和自定义 JSON 方法应按 JSON 的实际语义处理。自定义解码器收到独立输入字节，但若业务方法自行引用全局可变对象，缓存不能保证该对象独立。编码失败不发布新值；解码失败不交付部分结果，也不自动删除条目。

手动 Put 的编码与各读取者的解码同步执行，context 无法强制终止它们，其 panic 和 Goexit 保留 Go 调用语义，框架 defer 仍归还操作责任。共享 loader 及其编码在 owner 执行者中归类异常；两种路径均不自动重放，不从回调中同步关闭包含自己的 owner。

## 时间与失效

场景 `ExpireAfter` 必须大于零且不超过 365 天，从每次成功写入时计时。普通读取不续期；成功回源/刷新或手动 Put 重新计时，业务缺失哨兵使用相同 TTL。失败的加载或编码不更新旧值的年龄。TTL 表示进入本层后的保留时间，不代表数据库数据的新鲜度。

`Remove` 在同一发布锁内撤销该场景/key 已登记的写入票据，再删除当前副本。成功返回后，原 Put、共享 loader 和刷新不能重新发布本地结果；回填时返回 `ErrLocalSuperseded`。`LocalCache.Invalidate` 的精确场景失效采用相同规则。撤销不终止正文或 defer，原执行仍占容量；旧共享 loader 未真实退出且没有新手动值可读时，同 key 新读取返回 `ErrLocalSuperseded`，不另开重复 loader。

删除后的新 Put 可以取得新票据，其值不被已撤销的旧工作覆盖。普通 Put 本身不撤销其它写入权，未发生失效的并发 Put/loader 仍按实际发布时间覆盖。`Clear` 推进整个场景的代际：随后准入的读取不读取旧代际，先前尚未发布的 Put 或 loader 返回 `ErrLocalSuperseded`。已经取得副本或终态的重叠读取仍可完成，删除不撤回已交付值。旧 loader 继续计费到真实退出，旧代际条目仍占策略容量，直到原 TTL、淘汰或 owner 关闭时回收。

写入票据仅在实际 Put 或 loader 尚未结束时存在，结束即删除，不为历史 key 保留失效墓碑。`Snapshot().Writing` 包含已被撤销但尚未退出的写入，上限为 `MaxOperations + MaxLoads`；`WriteKeys` 是这些票据涉及的内部身份数。票据、用户对象和编码临时空间不属于存储策略成本。票据撤销只约束当前本地 owner，不阻止业务 loader 对数据库或 Redis 的外部副作用。

Clear 不注销场景，也不允许借清空更换类型或 TTL。更换合同需构造新的 owner 或使用另一稳定场景名，并由宿主管理旧 owner 的关闭。这里只处理进程内缓存，不提供跨进程失效、持久去重或事务可见性。

## 预算

| 配置 | 默认值 | 有效范围 |
| --- | --- | --- |
| `MaxScenes` | 128 | `1..4096` |
| `MaxEntries` | 65536 | `1..1048576`，全部场景共享策略条目预算 |
| `MaxCostBytes` | 67108864 | `1024..1073741824`，全部场景共享成本账本 |
| `MaxValueBytes` | 1048576 | `1..67108864`，且不超过 MaxCostBytes |
| `MaxKeyBytes` | 4096 | `1..4096`，业务 key 原文字节 |
| `MaxOperations` | 256 | `1..65536`，真实执行中的全部操作 |
| `MaxLoads` | 64 | `1..65536`，共享 loader、编码和回填 |
| `LoadTimeout` | 5 秒 | 大于零且不超过 24 小时 |

每项策略成本为 `max(ceil(MaxCostBytes / MaxEntries), 编码字节数 + 完整内部身份字节数 + 128)`。最低成本同时限制条目数；128 是固定的记账开销，不表示所有 Go 对象的实际内存大小。单项完整成本超出总预算时返回 `ErrLocalValue`，即使编码正文没有超出 MaxValueBytes。

写入串行提交到 Ristretto，替换值先排干删除，再按新项参与容量准入。`Put` 返回 false 表示没有保留本项，不能当作业务失败；true 也不是未来必然命中的保证。容量淘汰可能发生在任何后续写入。替换时读到短暂缺失符合缓存合同，不能用缓存代替权威数据。

MaxCostBytes 是策略账本上限，插入与淘汰交接时可额外持有一个待写条目；活动操作及共享回源还可能持有编码和解码副本。编码临时分配、自定义方法、策略计数器、调用方返回后保留的对象均不包含在该数字中。MaxOperations 限制同时进行的调用数量，MaxLoads 单独限制仍在执行的回源；容量满立即拒绝，不增加容量等待队列。该组件不提供整个进程的 RSS 硬上限。

## 生命周期与观察

`StopAdmission()` 永久关闭所有场景准入和新注册，并协作取消共享 loader；`Wait(ctx)` 等待已有调用、实际回源及底层维护 goroutine 真实退出；`Close(ctx)` 合并这两个动作。Wait 本身不会停止准入。句柄值复制共享关闭状态；场景句柄没有关闭整个 owner 的权限。

Close 的等待超时不表示 loader、自定义编码器或解码器已停止，实际责任仍分别计入 Loading 或 Active，撤销的写入仍计入 Writing。迟到编码在发布前复验关闭、执行取消、场景代际和写入票据；不会在停止后发布新条目。再次 Wait/Close 观察同一份收尾，直到成功后才能撤下这些回调依赖的资源。

`Snapshot()` 返回 Closed、Drained、Scenes、Active、Capacity、Loading、LoadCapacity 与成本账本。Closed 是停止准入，Drained 才表示底层关闭完成；UsedCostBytes 只解释策略占用，不将它当作堆内存或完整业务数据年龄。

[缓存入口](README.md) · [应用装配](../docs/managed-capabilities.md)
