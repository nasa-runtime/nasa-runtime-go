# 纯本地类型化缓存

`LocalCache` 是应用显式拥有的 Ristretto 缓存。它不依赖 Redis、不安装全局 L1，全部场景共享存储策略与操作容量。场景注册固定 Go 值类型和硬过期时间；同名合同冲突在注册时返回错误。使用者取得 `LocalScene[T]`，资源关闭权限保留给 owner。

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

当前入口提供手动 `Put`、硬过期 `Get`、按 key `Remove` 和整场景 `Clear`，不会自动调用 loader 或发起后台刷新。全局 `Cached[T]` 的两层读取及刷新使用另一套存储，不能将两个入口混用为同一个 scene owner。

## 缺失与值所有权

| 结果 | 意义 |
| --- | --- |
| `Cached=false` | 没有可用条目，可能未写入、被淘汰、过期或已清空 |
| `Cached=true, Found=false` | 已缓存业务明确缺失；Value 为 T 的零值 |
| `Cached=true, Found=true` | 已缓存业务值，零数值、空字符串和 nil 都可以是该值 |

`Put(..., found=false)` 忽略传入 value，保存独立的缺失哨兵。found=true 时用 `encoding/json` 编码，内部保留字节；每次命中使用独立输入副本重新解码。普通 map、slice 和包含引用的结构体不与缓存共享可修改存储。调用者必须保证编码期间输入稳定。

这是 JSON 值合同，不是任意 Go 对象的逐位复制：未导出字段、接口中的具体类型、时间内部状态和自定义 JSON 方法应按 JSON 的实际语义处理。自定义解码器收到独立输入字节，但若业务方法自行引用全局可变对象，缓存不能保证该对象独立。编码失败不发布新值；解码失败不交付部分结果，也不自动删除条目。

自定义编码/解码方法同步执行，context 无法强制终止它们。panic 和 Goexit 保留 Go 调用语义，框架 defer 仍归还操作责任；缓存不捕获后自动重放这些方法，不从回调中同步关闭包含自己的 owner。

## 时间与失效

场景 `ExpireAfter` 必须大于零且不超过 365 天，从每次成功写入时计时。Get 不续期；业务缺失哨兵使用相同 TTL。失败的编码不更新旧值的年龄。TTL 表示进入本层后的保留时间，不代表数据库数据的新鲜度。

`Remove` 排干当前代际中一个 key 的删除，不影响其它场景，但不阻止先前已开始编码的 Put 随后写入。`Clear` 推进整个场景的代际：随后准入的 Get 不读取旧代际，先前尚未发布的 Put 返回 `ErrLocalSuperseded`。已经准入的读取可以完成；旧条目仍占存储策略容量，直到原 TTL、淘汰或 owner 关闭时回收。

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

每项策略成本为 `max(ceil(MaxCostBytes / MaxEntries), 编码字节数 + 完整内部身份字节数 + 128)`。最低成本同时限制条目数；128 是固定的记账开销，不表示所有 Go 对象的实际内存大小。单项完整成本超出总预算时返回 `ErrLocalValue`，即使编码正文没有超出 MaxValueBytes。

写入串行提交到 Ristretto，替换值先排干删除，再按新项参与容量准入。`Put` 返回 false 表示没有保留本项，不能当作业务失败；true 也不是未来必然命中的保证。容量淘汰可能发生在任何后续写入。替换时读到短暂缺失符合缓存合同，不能用缓存代替权威数据。

MaxCostBytes 是策略账本上限，插入与淘汰交接时可额外持有一个待写条目；活动操作还可能持有编码和解码副本。编码临时分配、自定义方法、策略计数器、调用方返回后保留的对象均不包含在该数字中。MaxOperations 限制同时进行的操作数量；容量满立即返回 `ErrLocalFull`，不会创建等待队列。该组件不提供整个进程的 RSS 硬上限。

## 生命周期与观察

`StopAdmission()` 永久关闭所有场景准入和新注册，`Wait(ctx)` 等待已有操作及底层维护 goroutine 真实退出；`Close(ctx)` 合并这两个动作。Wait 本身不会停止准入。句柄值复制共享关闭状态；场景句柄没有关闭整个 owner 的权限。

Close 的等待超时不表示自定义编码器或解码器已停止，原操作仍计入 Active。迟到编码在发布前复验关闭、调用取消和场景代际；不会在停止后发布新条目。再次 Wait/Close 观察同一份收尾，直到成功后才能撤下这些回调依赖的资源。

`Snapshot()` 返回 Closed、Drained、Scenes、Active、Capacity 与成本账本。Closed 是停止准入，Drained 才表示底层关闭完成；UsedCostBytes 只解释策略占用，不将它当作堆内存或完整业务数据年龄。

[缓存入口](README.md) · [应用装配](../docs/managed-capabilities.md)
