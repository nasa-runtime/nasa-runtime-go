# naml

`naml` 在固定环境快照和有限预算内求值内存配置树，提供严格 JSON 文档解码、完整候选、实际字段依赖及环境命中记录。解析失败不修改输入，也不发布应用状态。适用于宿主已取得配置后，在构造组件之前处理 `${ENV:default}` 和 `${application.name}`。

## 使用

```go
environment, err := naml.CaptureEnvironment()
if err != nil {
    return err
}
resolver, err := naml.NewResolver(environment, naml.Options{})
if err != nil {
    return err
}
candidate, err := resolver.Resolve(ctx, map[string]any{
    "application": map[string]any{
        "name": "service",
    },
    "log": map[string]any{
        "path": "${LOG_PATH:/usr/local/logs/${application.name}}",
    },
})
if err != nil {
    return err
}
configuration := candidate.Tree()
```

导入路径为 `nasa/naml`。示例是宿主函数中的片段，`ctx` 由宿主提供。`CaptureEnvironment()` 只捕获一次进程环境；需要明确输入时使用 `NewEnvironment()`。向 `NewResolver()` 传 nil 表示空环境，不隐式读取进程。显式捕获后的进程环境变化不会改变已有求值器。

`Resolve()` 接受非 nil 的 `map[string]any` 根，嵌套容器只能是 `map[string]any` 和 `[]any`，标量支持 nil、bool、string、原生整数、有限浮点数及有效范围内的 `json.Number`。整数归一为 int64/uint64，浮点归一为 float64，`json.Number("-0")` 保留为浮点负零；超出整数范围的整数字面量、NaN、Infinity 和任意业务对象拒绝。类型化 nil 映射或切片表示空容器。调用期间宿主不得并发修改输入；成功返回后可修改输入和 `Tree()` 返回的容器，均不会影响已完成候选。求值器可并发使用，使用后不可复制。

## 严格 JSON 文档

`NewJSONDecoder()` 接收 `DecodeOptions`，其 `SourceBytes` 默认为4MiB，`Limits` 使用上文相同的默认树预算。`Decode()` 只解析宿主已经取得的完整字节，不根据名称打开文件或请求远端：

```go
decoder, err := naml.NewJSONDecoder(naml.DecodeOptions{})
if err != nil {
    return err
}
document, err := decoder.Decode(ctx, body)
if err != nil {
    return err
}
candidate, err := resolver.Resolve(ctx, document.Tree())
if err != nil {
    return err
}
```

`body` 是宿主提供的字节切片，调用期间不得并发修改。必须为唯一完整 JSON 映射，允许开头一个 UTF-8 BOM；空输入、截断、尾随第二份文档、非映射根、非法 UTF-8、非有限数和整数溢出均拒绝。同一映射内按解码后的确切键名检查重复，`"a"` 和 `"\u0061"` 视为相同名称，不采用后值覆盖。孤立 UTF-16 surrogate 明确拒绝，合法配对解码为 Unicode 字符；不使用替代字符掩盖不合法材料。字段键沿用配置路径限制。

解码逐节点构造映射和数组，不根据输入声明预分配整棵树。SourceBytes 在标准库 token 缓冲之前检查；节点、深度、路径及单项/累计文本预算在候选构造时检查，数字文本在数值转换前计费。标准库的单个 token 临时分配受 SourceBytes 限制，可能大于更小的 StringBytes 候选限额。`TextBytes` 按解码后的键和字符串、原始数字 token、布尔/null 文本计费；`Visits`、`Tokens`、`ExpandedBytes` 属于随后 Resolver 的独立求值阶段，此时不消耗。单份正文的解析成本不代表未来多来源合并的总预算。

结果是未求值的 `ParsedDocument`，`${...}` 保持原样。`Tree()` 返回独立容器；`Digest()` 返回完整原文的 SHA-256 副本，包含 BOM 和空白区别，不是语义摘要、签名或配置生效版本。`Report()` 提供规模，普通格式化和 slog 不输出正文或摘要。成功解析不表示表达式可求值或业务配置有效，宿主显式调用 Resolver 后才获得求值候选。错误和取消不会修改已经返回的文档或候选。

## 表达式与权限

每个引用按以下顺序选择：

1. 确切配置路径，例如 `application.name` 或 `servers[0].port`；当前字段对自己的引用跳过这一项。
2. 原样环境名称。
3. 点号和连字符转下划线、ASCII 小写转大写后的环境名称。
4. 冒号后的默认值，允许嵌套引用和空默认值。

环境空字符串属于命中。明确命中的配置 null、数组或映射返回 Binding，不退回环境或默认值。整值引用保留布尔或数字类型，内嵌引用转为文本；普通默认文本和环境原值保持字符串，不隐式推断布尔或数字。浮点文本采用最短往返表示，绝对值在 `[1e-5, 1e16)` 使用十进制，整数形式附加 `.0`，其它非零值使用带符号的指数形式。

`$${name}` 输出字面量 `${name}`。环境值、已经解析的引用结果和转义结果不会再次作为表达式执行。默认分支即使未采用也必须语法合法，但只有实际采用的分支才访问依赖或环境。`${${NAME}}` 等动态名称拒绝；实际配置依赖成环返回 Cycle。字段键不能包含点号、方括号、控制字符或为空；引用路径最多4096字节、128段，数组索引必须非负且在当前平台 int 范围内。引用首尾空白被去除，路径内部 ASCII 空白或控制字符拒绝。

`RestrictFallback()` 生成共享不可变值的新环境快照，参数是允许查询的确切名称。空名单禁止全部查询；原样候选未获授权时立即返回 Denied，即使它不存在，也不能绕过权限尝试规范化名称或默认值。配置树命中不查询环境。白名单和环境各自最多4096项、2MiB名称与值字节；重复名称拒绝。环境名称须为 UTF-8，非法编码的值只在实际查询时拒绝；进程捕获时非法名称在计入预算后忽略。

`DisableEnvironment` 禁止环境回退，`DisablePlaceholders` 保持全部字符串原样，`PreserveUnresolved` 只保留语法合法但没有值和默认值的引用。它们在创建求值器时固定，不由业务配置自行提高权限。

## 容量与失败

零值 `Options` 使用下表预算。自定义 `Limits` 必须完整提供正值；Depth 最多256。预算限制候选工作量，不代表进程 RSS 上限，也不限制宿主调用前已分配的输入。

| 限额 | 默认值 | 计费范围 |
| --- | --- | --- |
| Depth | 64 | 树深度、表达式嵌套和依赖求值栈 |
| Nodes | 100000 | 输入树全部节点 |
| StringBytes | 1MiB | 单个字符串、数字输入文本和展开后的文本 |
| TextBytes | 32MiB | 输入键、字符串、json.Number 原始文本和其它规范化标量文本 |
| PathBytes | 32MiB | 输入节点的规范化路径累计字节 |
| ExpandedBytes | 16MiB | 实际展开文本，缓存再次命中也计费 |
| Visits | 200000 | 全部节点与引用访问，缓存命中也计费 |
| Tokens | 100000 | 全树语法节点，包含未采用的默认分支 |

容器分配和候选结果文本复制前检查相应预算，语法中间态受输入及语法节点预算限制；循环输入容器由有限深度拒绝。上下文在复制、解析和依赖边界检查，取消不会返回部分候选，也没有用于强行中断同步工作的后台 goroutine。

`ConfigError.Kind()` 是固定类别；默认错误格式不含字段名或正文。`Path()`、`Tree()`、`Dependencies()` 和 `EnvironmentAccesses()` 是显式数据访问入口，返回的业务名称或值可能敏感，由宿主保护。快照和候选的普通格式化及 slog 属性只显示规模。

组件通过 `nalog.For("naml")` 输出准备、完成和有效观察 INFO，容量或期限 WARN，其它解析拒绝 ERROR，取消 INFO。故障使用固定来源门禁，不按字段名扩张状态，不输出原始配置、环境值或底层错误正文。候选返回包含本次日志输出责任；同步输出阻塞可能延长调用，独立求值不持共享配置锁。成功解析不意味着配置已绑定、业务校验通过或资源已经生效。

## 范围

本组件处理内存树、环境回退及严格 JSON 文档解码。来源文件读取、YAML/TOML 文档解码、多来源合并、imports、profile、`APP__` 覆盖、字段类型提示、选择性解析、业务类型绑定、watch、密钥和资源热替换均由其它装配层承担，当前 API 不提供这些能力。宿主使用 YAML 库时，应先自行限制来源大小并校验重复键等文档语义，再调用此处的求值器；直接解码成 map 不能恢复已丢失的重复键信息。

表达式的查找、转义和标量合同采用严格模型。Go 的根映射限制、原生数值范围、错误类别及全树语法/路径预算独立定义，不能据组件名称推导其它语言的全部配置运行时已经可用。组件不自行初始化或关闭全局日志，也不持有运行时连接和应用发布权。
