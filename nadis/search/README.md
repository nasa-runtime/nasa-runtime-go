# Redis Search

`nasa/nadis/search` 提供文档元数据、索引、查询、聚合及 JSON 数组操作。Redis 服务需安装实际使用的 Search/JSON 能力；普通 Redis 连通不证明模块可用。

## 初始化与用法

通过字段 `redis` 标签及占位字段 `_` 上的 `rs` 标签声明文档。`IndexSchemaOf[T]`、`RegisterDocument[T]` 和执行器的 `Meta()` 返回独立元数据快照。实际读写沿用按类型冻结的声明。`Bind[T](ctx, client)` 构造 `SearchActuator[T]`，`EnsureIndex(ctx, policy)` 显式处理索引。支持的标记见 [reflect.go](reflect.go) 和 [DocMeta](doc.go)。

`Save`、`FindByID`、`RemoveByID` 提供文档操作；`NewQuery` 的 TagEq、Between、TextMatch、GeoWithin、Limit 等表达查询，`NewAggregate` 描述聚合。`NewJsonArrayOps[T]` 处理数组布局，不等于普通 HASH 索引。

可从同一个 `Query` 或 `Aggregate` 值派生多个不同条件的请求。追加条件、分组、计算列或排序只影响返回的分支。

HASH 文档支持指针形式的可空标量。非空指针保存所指向的值，包括零、空字符串与 `false`。nil 指针在完整写入时移除对应 Redis 字段，读取缺失字段得到 nil。

读取 HASH 时，整数按字段声明的位宽解析。文档字段无法解码时报告字段名和类型，错误正文省略 Redis 中的原值。

编码 RedisJSON 文档时递归省略对象的空成员，保留数组中 `null` 的位置、布尔和数值零值，以及 Go JSON 编码产生的数字文本。RedisJSON 和 Redis Search 的索引仍各自按后端数值类型处理。

数组追加和覆盖要求 JSON 根对象的 ID 属性名、类型和值与数组元数据及原业务 ID 一致。整数身份按有符号 64 位精确比较，涉及浮点表示时要求绝对值小于 `2^53`。批量追加在发送任何分组前校验全部正文。

Redis 在同一次脚本执行中确认已有键的根类型是数组，再追加或覆盖；物理根类型不符时保留原值。批量写入携带脚本正文，首次连接或脚本缓存被清空后也可发送。跨数组键的批量操作可能部分成功，按分组与 ID 回读确认。

按 ID 读取、判断存在、删除和覆盖时，绝对值达到 `2^53` 的整数要求全部命中项使用 RedisJSON 整数身份。Redis 在同一次脚本中检查与执行，命中历史浮点值时保留现有记录并返回错误。ID 属性按完整名称选择，无法安全定位的身份条件在发送前拒绝。

数组条件查询、计数和删除按实际存储字段名或声明的单值 `json_path` 选择成员。路径支持对象属性和数组下标，拒绝递归、多值和过滤表达式。空 TAG 候选不选择任何子文档。

## 配置与边界

索引名称、前缀、字段类型、别名与分桶决定持久布局，跨语言应用必须逐项一致。宿主批准索引创建/删除，`DropIndex(deleteDocuments)` 的文档删除选项具有数据影响。查询的 Raw、聚合表达式和 JSONPath 不能直接接受不受信任输入。

`EnsureIndex` 使用 Redis 报告的索引定义验证当前声明。Redis 提供字段来源时，必须与声明的 HASH 字段或 JSON 路径一致，漂移需要显式选择重建。

调用携带 context；客户端和连接池由宿主拥有，本组件不读取统一 YAML。显式设置分页与返回字段规模，不能把查询 builder 当作总内存预算。多条保存/删除不构成跨文档原子事务，网络失败可能留下部分效果；保留业务身份以查询实际状态。

## 观测与关闭

观察命令错误、索引是否存在、分页规模和后端延迟。没有独立后台 owner 或关闭方法；所有请求完成后由宿主关闭共享客户端。

[Redis 说明](../README.md)
