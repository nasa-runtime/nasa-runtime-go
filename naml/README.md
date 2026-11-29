# naml

`naml` 在固定来源权限、环境快照和有限预算内处理配置，提供受控文件与目录读取、来源证据复验、固定 profile 选择、有界文件名匹配与自然排序、严格 imports 声明与本地文件装配、绑定来源证据的分阶段引导、有界最终值与文件观察指纹、不可变来源观察计划、有界事件关联、重扫信号和受管来源轮询、严格 JSON/YAML/TOML 文档解码、有界 Reader 读取、有序文档合并、环境覆盖、字段类型提示、受检 Go 类型绑定、完整或选择性候选、实际字段依赖及环境命中记录。解析失败不修改输入，也不发布应用状态。适用于构造组件之前取得和校验配置，并处理 `${ENV:default}` 和 `${application.name}`。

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

## 读取已求值子树

`Resolution.Lookup(ctx, "servers[0].port")` 从同一份完整求值结果读取独立节点副本，不再次解析表达式、不读取环境或来源，也不创建缺失节点。空路径表示根；存在的 `null` 返回 `nil, true, nil`，缺失返回 `nil, false, nil`。非法路径或取消不交付部分副本。

路径支持`a.b[0]`和静态双引号对象选择段，例如`["space key"].items[0]`、`["ns::Reader::Find"]`。
双引号内容使用严格JSON字符串语法，不执行其中的表达式；空键、控制字符、非法UTF-8、非法转义或孤立surrogate拒绝。
裸字段中的ASCII空白仍拒绝，双引号可以精确选择已有空格键；不支持单引号、动态键或动态数组下标。
原文和规范路径都最多4096个UTF-8字节，最多128个字段或数组段；数组下标为当前平台int范围内的
非负十进制数，前导零允许。点号分隔字段，`[0]`保持数组身份，`["0"]`保持对象键身份，不将`/`当作分隔符。
整条路径先校验，因此前段缺失不会掩盖后段非法语法。

可用裸字段表示的双引号键会规范化为短形式，例如`["servers"][00]["port"]`与`servers[0].port`是同一身份。
双引号中的点和方括号是原样键正文，`["a.b"]`不会读取嵌套的`a.b`。默认配置输入仍拒绝含点或方括号的键，
宿主可以按下述选项显式保留这类原样名称；选择路径本身不扩大解码或求值的键许可。
查找、选择、依赖记录、脱敏、字段提示、环境字面量保护与Prepared.Protect共用上述规范身份和祖先边界。

每次只复制所选子树的容器，规模与深度由原 Resolver 预算约束；路径遍历、逐节点复制和交付前检查取消。它不另设并发调用总内存预算，不把返回副本自动脱敏。正常命中和缺失不逐次输出日志，失败与恢复使用固定有界门禁；取消为 INFO，期限与容量为 WARN，其它失败为 ERROR。同步日志结束前调用仍有责任。

## 显式字面对象键

`AllowLiteralKeys`是宿主代码选择的Go扩展，默认false。开启时，`a.b`、`list[0]`等对象键原样保留，
通过`["a.b"]`、`["list[0]"]`选择；它们可与嵌套对象`a.b`、数组元素`list[0]`同时存在，互不覆盖。
空键、控制字符、非法UTF-8、重复原键、4096字节单键及全部节点、文本、深度和路径预算继续生效。
路径费用包含必要的双引号和转义，不能以短原键绕过规范路径预算。

| 选项位置 | 控制范围 |
| --- | --- |
| DecodeOptions.AllowLiteralKeys | JSON、YAML、TOML来源中的原样对象键；TOML点分语法仍表示嵌套，带引号的点才是键正文 |
| Options.AllowLiteralKeys | Resolver输入树及JSONHint生成对象的键 |
| OverlayOptions.AllowLiteralKeys | 覆盖前输入树、分隔符切分后的环境字段段及结构化JSON对象键 |
| BindOptions.AllowLiteralKeys | Binder输入及naml结构标签中的精确原键，不展开成深层绑定 |

各阶段独立冻结宿主选项，配置正文不能自行启用。处理同一树时，为实际参与的阶段显式开启：

```go
decoder, err := naml.NewYAMLDecoder(naml.DecodeOptions{AllowLiteralKeys: true})
if err != nil {
    return err
}
resolver, err := naml.NewResolver(nil, naml.Options{AllowLiteralKeys: true})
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

FileConfigOptions装配本地文件时，对应设置为`Source.Load.Decode.AllowLiteralKeys`、`Resolve.AllowLiteralKeys`
及`Overlay.AllowLiteralKeys`，关闭环境覆盖仍会校验其输入树策略。Prepared派生保护和提示保留原模式，
后续`Tree()`副本或新配置不能改变已有句柄。来源、依赖和环境覆盖记录使用同一无歧义规范路径。
字面键许可不改变环境Separator、字段提示、表达式权限、来源访问或组件目录资格。

## 已求值结果的显式脱敏

`Resolution.Redact(ctx, paths)`复制完整已求值树，把显式路径命中的节点替换为固定字符串`naml.Redacted`（`<redacted>`）。不再执行表达式、类型提示、环境查询或来源读取，保留其它字段的确切类型和字面量；原候选和先前投影不被修改。

```go
ordinary, err := candidate.Redact(ctx, []string{
    "security.signing_key",
    "clients[0].credential",
})
if err != nil {
    return err
}
configuration := ordinary.Tree()
```

完整路径列表在复制正文之前校验。每次最多8192条声明，原文累计最多1MiB；重复声明同样占输入额度。单条沿Lookup的4096字节、128段及当前平台int下标规则，非空，不能把整个映射根替换为字符串。数组下标按规范形式处理，重复和重叠路径允许；缺失或非容器父节点不创建新结构。原本存在的null、标量、对象或数组都可整体替换，数组替换元素时保留位置和长度。

结果仍是不可变Resolution，可交给普通配置快照或Binder使用。Report、Dependencies和EnvironmentAccesses保留原始求值事实，不表示脱敏后树的尺寸或一次新的求值；需要实际投影大小或摘要时，应对结果另行执行有界Fingerprint。复制工作受原候选结构规模约束，替换最多引入8192份固定的10字节标记；这不是全部并发调用的RSS预算。

脱敏只作用于明确命中的位置，不发现秘密、不解析`secrets`声明，也不追踪同一文本或表达式结果在其它字段中的副本。宿主应声明所有需要遮蔽的位置，并保持原候选只对授权的材料准备者可见。这里丢弃的是投影中的引用，不是安全擦除原候选或运行时字符串。

取消在声明、节点复制、路径遍历和最终边界检查，失败或异常不交付部分投影。最终检查通过后的取消不会撤销已完成结果，同步日志仍由原调用等待。固定失败门禁记录拒绝、抑制数和恢复，不输出路径、原文或摘要；完成INFO只表示投影准备完成，不表示应用已经发布。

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

## 严格 YAML 文档

`NewYAMLDecoder()` 复用 `DecodeOptions`，`Decode()` 返回同一 `ParsedDocument` 类型。必须为唯一完整 UTF-8 映射文档；BOM、普通块/流映射、数组、引号、块文本、已完成的值锚点及别名可用。字段名必须是字符串，重复键、复杂键、键上的锚点、隐式合并键、自循环或未定义别名拒绝。未知标签不触发外部加载，只接受完整标准 URI 对应的 str/int/bool/null/float/map/seq。

解析器逐节点回调，naml 在进入子树时检查预算，超限或取消立即停止读取后续语法。`Nodes`、`Depth`、`TextBytes`、`PathBytes` 计费候选树和别名展开，数字按原文计费。锚点名称也占用文本预算；锚点表只引用已经完整结束的内部不可变子树，别名逐节点预约并复制容器。`Tokens` 限制包含字段键、指令及属性包装的语法回调，消耗通过 `DocumentReport.SyntaxNodes` 观察；额外语法包装栈最多为 Depth 的三倍。扫描器的单个 token 临时材料受 SourceBytes 约束。不同阶段的预算相互独立，不代表 RSS 或多来源总量限制。

隐式类型使用固定规则，文档的 `%YAML` 指令不会改变配置类型：true/false 的三种常见大小写是布尔，null/Null/NULL/`~`/空值是 null；yes/no/on/off 保持字符串。整数支持一个前置符号和小写 0b/0o/0x 基数前缀，前导零仍是十进制，下划线不作为数字分隔符。整数范围保持 int64/uint64，有限浮点为 float64；日期文本保持字符串。显式类型标签优先于引号，普通引号与块文本阻止隐式类型转换。YAML 整数 `-0` 是整数零，浮点 `-0.0` 保留负零。

带标签的块映射键须采用显式键形式，例如：

```yaml
? !!str <<
: literal
```

不支持将这一形式缩写为 `!!str <<: literal`；该输入返回 Unsupported，避免把键标签误用于整个映射。也可将 `<<` 写成普通引号键。解析合同不承诺接受完整 YAML 规范的所有语法；格式和能力拒绝不会回退到宽松解码。

组件固定使用流式解析后端的具体依赖版本。后端的临时节点和 token 会复用，naml 只保留自有容器和字符串；不会将后端节点身份当成配置字段身份。错误丢弃后端可能包含正文的说明，事件沿用固定来源和级别规则，不记录配置原值、来源名或摘要。

## 严格 TOML 文档

`NewTOMLDecoder()` 提供相同的 `Decode()` / `DecodeReader()` 文档接口，来源装配用 `TOMLSource` 明确选择格式。支持 TOML 字符串、整数、有限浮点、布尔、数组、点分键、显式表、内联表和表数组；多行内联表、尾逗号及省略秒的日期时间按 TOML 语法处理。普通字符串保留 `${...}`，由后续 Resolver 求值。

```go
decoder, err := naml.NewTOMLDecoder(naml.DecodeOptions{})
if err != nil {
    return err
}
document, err := decoder.DecodeReader(ctx, source)
if err != nil {
    return err
}
```

来源必须是 UTF-8，可有一个前导 BOM；第二个 BOM 拒绝。空或纯空白来源返回 Format，仅含注释的 TOML 是有效空映射。单份来源原文仍默认最多4MiB，并受后端 uint32 位置范围限制。组件固定使用 `github.com/pelletier/go-toml/v2` 的具体版本及其表达式解析接口；后端节点只在当前表达式迭代期间有效，结果不保留后端节点或来源切片。

**后端构造语法树之前先执行有限词法预检。** Tokens 限制字符串、未引用片段及各结构分隔符的累计数量，空白与注释不计入；数字中的点号也独立计费。预检正确跳过引用和转义内的结构符号，将数组/内联表括号嵌套限制在 Depth 加两层表头包装之内。DocumentReport.SyntaxNodes 给出该计数，SourceLoader 与其它来源共用剩余 SyntaxNodes 额度。

预检通过后，后端每次构造一条表达式的临时语法树；naml 在转换每个候选节点之前检查真实 Nodes、Depth、TextBytes 和 PathBytes。表数组路径使用实际下标，不能为每条表声明重置深度。后端单表达式的临时节点受 Tokens 约束，单个 token 临时文本受 SourceBytes 约束；这些限额不等于 RSS 上限。取消在预检扫描、表达式及候选节点边界检查，不承诺在后端单次解析内部即时打断。

重复字段、表重复定义、普通数组改成表数组、标量当作父表和扩展已经封闭的内联表均返回 Format。隐式父表可以通过表头补充定义一次；点分赋值定义的表不能再用表头重新定义，表头已定义的子表也不能通过点分赋值重开。表数组后续子表声明进入最近一项。点分键表达嵌套结构，带引号的字面点号和方括号默认返回Invalid，显式DecodeOptions.AllowLiteralKeys时保持原键并使用双引号选择路径；控制字符和空键始终拒绝。

正整数支持 uint64 上界，负整数支持 int64 下界。十进制前导零、非法下划线位置、带符号的非十进制值和溢出拒绝；二、八、十六进制前缀必须小写。整数 `-0` 为整数零，浮点 `-0.0` 保留负零，nan/inf 不能进入配置树。键与字符串按解码文本计费，数值按原始 token 计费，包括基数前缀和下划线。每次声明的全部键段都在复制前计入文本预算，包括复用父表的路径段；重复表头不重复收费已存在的候选节点，全部声明仍受来源字节与词法预算约束。

日期与时间使用明确的映射表示，例如 `1979-05-27T07:32:00Z` 成为 `{"$__toml_private_datetime":"1979-05-27T07:32:00Z"}`。它是普通配置映射，不赋予该键特殊求值或绑定权限，也不自动转换为 Go 时间对象。日期须为有效公历日期；时间保留秒省略，允许秒60，偏移范围最多23:59。t/z 规范为 T/Z，日期与时间间隔规范为 T，零偏移的负号规范为加号。小数截断到九位再去除尾零，但已声明的小数至少保留一位，例如 `.000` 变为 `.0`。

日期时间成本包含原 token、表示键和规范化文本，并为表示映射及其字符串分别计节点和完整路径。其格式与任何普通键值一样受预算约束。使用者可以显式读取或绑定该映射，再按业务要求处理时区和闰秒；组件不会隐式获取时区数据或读取其它来源。

## 有界来源读取

JSON、YAML 和 TOML 解码器都提供 `DecodeReader(ctx, source)`，其中 `source` 是宿主独占借出的 `io.Reader`。方法读取至明确的 `io.EOF` 后执行同一严格解码，不打开路径、不关闭来源，也不回退或重试已消费的输入：

```go
decoder, err := naml.NewYAMLDecoder(naml.DecodeOptions{
    SourceBytes: 4 << 20,
    ReadCalls:   65536,
})
if err != nil {
    return err
}
document, err := decoder.DecodeReader(ctx, source)
if err != nil {
    return err
}
```

`SourceBytes` 同样限制保留原文，最多额外消费一字节判定超限。读取缓冲不超过32KiB，原文缓冲的容量不超过 SourceBytes；扩容期间旧新分配可短暂同时存在，不承诺进程内存上限。`ReadCalls` 为0时采用65536，负数拒绝；计入每次真实 Read，包括零进展调用和最终 EOF 探测。正文恰好达到容量时仍需 EOF 证据。次数耗尽返回 Limit，连续100次 `(0, nil)` 返回 Unreadable；正字节进展重置连续计数。

最后一批数据和 `io.EOF` 同时返回属于完整来源。其它底层错误，包括包装或合并的 EOF，均返回不含原始正文的 Unreadable；非法读取长度也拒绝。失败不返回部分文档，但来源可能已被消费。来源的 panic/Goexit 保持原语义，并观察异常退出，不转换为正常返回。

上下文在实际 Read 前后检查。取消后不再启动下一次读取；若 Read 已阻塞，当前调用必须等待它真实返回才能交还责任，方法不创建遗留读取 goroutine。需要即时打断 I/O 时，宿主须为自身来源配置期限或明确的关闭策略，并负责最终关闭。调用期间不得并发消费、关闭或修改同一来源，除非来源自身支持宿主的取消策略。

`DocumentReport.SourceReads` 提供成功文档的实际读取次数；直接字节 Decode 为0。读取与文档解析各有独立完成、失败和恢复事件：读取完成不表示正文合法，解析失败不表示来源传输失败。事件不记录 Reader、文件名或原始错误；方法返回包含两个阶段的同步日志责任。

## 受控文件来源

宿主先通过 `os.OpenRoot` 取得受信目录能力，再交给 `NewFileLoader(root, options)`。FileLoader 借用 root；宿主在全部加载和复验结束后负责关闭 root。组件负责每次来源文件的打开和真实关闭，关闭成功后才解码、交付文档。

```go
loader, err := naml.NewFileLoader(root, naml.DecodeOptions{})
if err != nil {
    return err
}
loaded, err := loader.Load(ctx, naml.FileInput{
    Path: "application.toml",
    Format: naml.TOMLSource,
})
if err != nil {
    return err
}
document := loaded.Document()
// 宿主在候选发布门禁中显式复验来源，应用状态仍由宿主负责。
if err := loader.Revalidate(ctx, loaded.Evidence()); err != nil {
    return err
}
```

路径必须是规范相对路径，最多4096字节、有效 UTF-8、没有控制字符；绝对路径、`.`、`..`、重复分隔符或需要 Clean 改写的路径拒绝。格式须明确选择 JSONSource、YAMLSource 或 TOMLSource，不按扩展名猜测。`os.Root` 在实际访问中限制链接越界；相对符号链接可指向根内，绝对符号链接即使指向根内也拒绝。目录改名后仍使用原目录身份。硬链接和挂载点不被当作越界，不能将目录能力理解为设备、挂载或恶意本机写入者隔离；应使用宿主管理的普通配置目录。

当前文件能力支持 darwin、linux、freebsd、netbsd、openbsd、dragonfly，其它平台构造时返回 Unsupported。文件以只读、非阻塞标志打开，避免 FIFO 等待写入者；随后按实际句柄确认普通文件。目录、FIFO 和其它非普通文件拒绝，不能通过 Optional 绕过。普通文件的内核 I/O 仍可能阻塞；取消只在操作和 Read 前后观察，不启动逃离阻塞的后台 goroutine。

`Optional: true` 仅允许明确不存在时返回 `(nil, nil)`。打开报告不存在后会在根能力内核对路径前缀；已观察到的损坏链接、链接环、权限错误、越界链接、非法正文和关闭失败均拒绝。缺失观察不清除此前读取失败状态。检查不是文件系统事务，不能保证来源在返回后仍不存在；需要跟踪可选缺失时，宿主必须保留原来源计划。

读取前检查普通文件大小，完整读取继续执行 SourceBytes 与 ReadCalls 预算，并要求 EOF。读取后核对句柄与声明路径的设备/文件身份、大小、模式和修改时间，正文长度也须一致；已知变化返回 SourceChanged。每次调用独立使用 DecodeOptions，不提供跨多次 Load 的总预算。DocumentReport.SourceReads 包含实际读取和 EOF 探测，ParsedDocument.Digest 与 FileEvidence.Digest 来自同份原文。

FileEvidence.Path 与 Digest 是显式敏感数据入口；SameFile 可识别硬链接或符号链接指向同一文件，但不表示内容或权限范围相同。`Revalidate` 只接受同一加载器交付的有效证据，再次完整读取、关闭并核对元数据与原文 SHA-256；同长度、同修改时间的内容替换仍会拒绝。它不重新解析正文，也不重新发布配置。

元数据复核与摘要是观察证据，不构成文件系统快照：读取期间能恢复元数据的写入、文件身份复用，以及复验结束后的变化仍可能不被排除。需要事务式配置发布时，宿主须使用受控写入和发布协议，不能把一次 Revalidate 当作未来内容不变的保证。

任何退出路径都释放已经打开的文件，panic/Goexit 保持原控制流。Close 失败不交付候选，返回脱敏 CloseFailed；同时存在首要错误时通过 errors.Join 保留两个脱敏原因，另有固定关闭失败 ERROR 事件。加载与复验使用独立有限拒绝/恢复门禁；来源变化、容量和期限为 WARN，取消及可选缺失为 INFO。日志不输出路径、原文、摘要或底层错误，终态日志结束前调用仍未完成。

## 冻结的有序文件批次

`NewFileBatchLoader(root, sources, options)` 在构造时校验并复制完整 FileInput 列表，冻结根能力、顺序、格式、可选策略和 SourceLoadOptions。后续 `Load(ctx)` 不接收新计划，每轮从空基线装配；重载不会保留上轮已删除的字段，也不会让配置正文加入新的来源。

```go
loader, err := naml.NewFileBatchLoader(root, []naml.FileInput{
    {
        Path: "application.yaml",
        Format: naml.YAMLSource,
    },
    {
        Path: "override.json",
        Format: naml.JSONSource,
        Optional: true,
    },
}, naml.SourceLoadOptions{})
if err != nil {
    return err
}
candidate, err := loader.Load(ctx)
if err != nil {
    return err
}
merged := candidate.Document()
if err := loader.Revalidate(ctx, candidate); err != nil {
    return err
}
```

整批路径和格式在第一次打开文件之前裁决。MergeOptions.Sources 和 NameBytes 包含全部计划声明，缺失的可选文件也计费；NameBytes 按声明路径累计，单项仍最多4096字节。空计划拒绝，全部可选来源缺失返回 Missing；有效空配置可以由一份内容为 `{}` 的 JSON 文档声明。

读取下一份文件前，逐项取单份 DecodeOptions 与本轮剩余 MergeOptions 的较小值。原文字节、Read 次数、节点、文本、路径与语法成本累计计算，被后层覆盖的成本不退还。必要的原文字节、读取次数、根节点或 YAML 语法额度耗尽后停止，不再打开下一份文件；这一门禁也适用于可选声明。TOML 仅含注释时可使用零剩余语法额度，但仍消耗字节、读取与根节点预算。任一读取、解析、关闭或合并失败立即停止后续访问，不返回部分配置。

每份来源关闭后，以实际设备/inode 身份检查重复；相同路径、硬链接和符号链接别名不能让同一物理文件重复参与优先级，重复返回 Duplicate。不同文件的相同内容允许。全部实际来源成功后按原顺序合并，使用下面的深合并/替换规则。计划中的可选缺失不会产生合并来源记录；MergedDocument.Report 记录实际文档成本。

FileBatch.Evidence 返回与合并来源序号一致的新切片，元素是不可变文件证据；MissingPaths 返回按原计划顺序排列的缺失路径副本。两者是受保护的数据入口，默认格式化不展开材料。原计划、结果和旧候选不会因调用方修改返回切片或下一轮加载而改变。

批次 Revalidate 只接受同一加载器交付的完整候选，按冻结顺序核对已有文件的身份、元数据及原文摘要，并核对原来缺失的可选路径仍不存在。可选文件后来出现会改变来源优先级，因此返回 SourceChanged；损坏链接和权限错误仍拒绝。已有文件复验共享一轮 SourceBytes/ReadCalls 限额，缺失检查只访问元数据，其数量与路径长度受计划预算约束。首个失败停止后续访问，复验不重新解析、合并或应用配置。

批次读取和复验分别记录有限完成、拒绝与恢复事件。文件关闭责任、取消、异常退出、同步日志等待、根内链接和文件系统一致性的边界与单份 FileLoader 相同。它没有自动监听、定时轮询或应用发布权；profile 由下面的 ProfileLoader 装配，imports 声明由 ImportPlanner 单独解释，不能从文件内容隐式扩大已冻结计划。

## 固定 profile 选择

ProfileLoader 在必需主文件之后选择至多一份 profile 文档。环境或显式名称在构造时固定，后续 Load 不重新读取进程环境；文件内容中的 profile 字段不能改变来源计划。

```go
loader, err := naml.NewProfileLoader(root, environment, naml.ProfileLoadOptions{
    Base: naml.FileInput{
        Path: "application.yml",
        Format: naml.YAMLSource,
    },
    Profile: naml.ProfileOptions{
        Mode: naml.ProfileEnvironment,
        Pattern: "application-{profile}",
    },
})
if err != nil {
    return err
}
candidate, err := loader.Load(ctx)
if err != nil {
    return err
}
if err := loader.Revalidate(ctx, candidate); err != nil {
    return err
}
```

Base.Path 和 Base.Format 须明确提供，Base.Optional 必须为 false。ProfileOptions.Mode 的空值与 ProfileEnvironment 相同，从提供的不可变 Environment 查询确切的 APP_PROFILE；EnvironmentName 可替换该键，空值仍表示 APP_PROFILE。查询服从 RestrictFallback 白名单，拒绝优先于缺失，不使用环境覆盖名单。nil Environment 是空环境，不隐式捕获进程环境。

ProfileNamed 使用显式 Name，ProfileDisabled 关闭选择；两者均不查询环境。名称裁剪 Unicode 首尾空白，空值、环境未命中或关闭模式只读取主文件。名称原始输入最多4096字节，裁剪后最多128字节，须为有效 UTF-8，不能含 `/`、`\`、`..` 或控制字符；大小写和其它合法字符保留，不执行名称内的表达式。环境键最多4096字节，必须为有效 UTF-8 且无控制字符。

选择非空时 Pattern 必填，必须恰好包含一个 `{profile}`；模板与生成路径最多4096字节，全部生成路径在来源访问前遵守相同根内路径规则。没有选择时不使用模板。模板有后缀时只有一个候选；yaml/yml/json/toml 后缀裁剪空白并忽略大小写，其它后缀在读取前返回 Unsupported，Optional 不放宽格式权限。

模板生成的路径没有后缀时，固定候选顺序为原路径（按 YAML 解析）、追加 `.toml`、`.json`、`.yaml`、`.yml`。主文件在前，全部可能的 profile 路径都在构造时冻结并占用 Sources/NameBytes 容量，缺失候选也计入计划；无后缀模板通常需要至少6份计划容量。

已选择 profile 默认必须存在，所有候选缺失返回 Missing。显式设置 ProfileOptions.Optional 后可只使用主文件，但损坏链接、文件类型、读取、内容、关闭和容量错误仍拒绝。多份候选存在时返回 Duplicate，即使内容相同也不择一或叠加；主文件与 profile 的物理身份重复同样拒绝。

底层批次按声明顺序读取并解析所有候选，使用同一剩余总预算，随后裁决实际 profile 数量。因此某候选取得或解析失败时优先返回该来源错误；不能因为稍后会拒绝歧义就绕过来源预算或内容校验。后层覆盖不退还工作成本；成功只包含主文件以及零份或一份 profile，返回 FileBatch 保留全部缺失观察。

Revalidate 同时核对主文件、活动 profile 和所有未命中路径；另一后缀后来出现、原来可选缺失的文件出现、已有来源改变都会拒绝旧候选。新的 Load 可以观察固定候选集合内的新文件状态，但不改变已冻结名称、路径或策略。SelectedProfile 显式提供所选名称，普通格式化和事件只显示选择是否启用及数量，不记录名称或模板。

ProfileLoader 仅完成来源装配；环境覆盖、表达式、类型提示、绑定和业务校验仍由宿主显式连接。它不启动 watch、执行 imports 或应用资源。读取/解析失败不交付候选，完整 profile 裁决具有独立的有限完成、拒绝与恢复事件；取消、异常退出和日志等待继续保留当前调用的真实责任。

## 单目录名称快照与自然排序

FilePattern 为已经取得的单目录名称快照提供匹配和排序，不打开目录或文件：

```go
pattern, err := naml.NewFilePattern("config/*.yml", naml.PatternOptions{})
if err != nil {
    return err
}
expanded, err := pattern.ExpandNames(ctx, names)
if err != nil {
    return err
}
paths := expanded.Paths()
```

模式采用 `/` 分段的规范根内相对路径，最多4096字节，须为有效 UTF-8 且无控制字符。只允许文件名中的 `*` 和 `?`；拒绝绝对路径、父级路径、重复分隔符、目录通配、`**`、字符组、大括号与反斜杠。`*` 匹配任意数量的 Unicode 标量，`?` 匹配一个标量，二者不跨目录；没有模式元字符转义。文件名本身含星号时，模式中的星号仍是通配运算符。隐藏文件只在模式文件名明确以点号开头时匹配，`*.yml` 会匹配 `draft.tmp.yml`。

names 只包含文件名，不包含目录前缀，调用期间不可修改。全部名称在匹配前校验，包括不会命中的项：每项最多4096字节、有效 UTF-8、无 `/` 或控制字符，空名、`.` 和 `..` 拒绝。名称快照可以为空，零命中也成功；是否允许缺失由后续来源策略决定。精确模式同样只匹配传入快照，不自动假定该文件存在。

每个模式的结果独立按完整文件名自然升序排列。连续 ASCII 数字段按数值比较，等值时短数字段在前，数字不转换为固定宽度整数；其它字节按原始 UTF-8 比较，不折叠大小写、locale 或 Unicode 组合形式。例如 `config-1.yml`、`config-2.yml`、`config-02.yml`、`config-10.yml` 依次排列。命中名称重复返回 Duplicate；未命中名称重复不进入结果。

PatternOptions 的零值分别采用下列默认限额，负值拒绝：

| 限额 | 默认值 | 计费范围 |
| --- | --- | --- |
| Entries | 4096 | 全部输入名称 |
| Matches | 64 | 命中名称，包含尚未裁决的重复 |
| NameBytes | 4MiB | 全部输入名称字节 |
| PathBytes | 1MiB | 输出完整逻辑路径字节 |
| Work | 8Mi | 匹配状态步与排序、重复检测的保守字符比较跨度 |

每条完整输出路径还须不超过4096字节，先预约容量再构造。Work 不包含名称校验的全部 CPU 指令；名称校验另受 Entries、NameBytes 与单项长度约束。星号回退和自然排序都消耗工作预算，不能只凭名称短或命中少就绕过计算成本。取消或超限后不再比较后续材料，排序可以完成剩余有限调度步骤再返回错误；没有用于中断同步计算的后台 goroutine。这些计数不代表耗时或 RSS 上限。

PatternExpansion.Report 提供 Entries、NameBytes、Matches、PathBytes、Work，Paths 返回独立切片。FilePattern.Path、Directory、IsGlob 是明确的规则访问入口，Directory 在根目录时为 `.`；模式与结果的默认格式化及事件不展开名称。完整匹配有固定来源的完成、拒绝与恢复事件，终态日志结束前调用仍未完成。

结果只是逻辑路径，不证明来源存在、是普通文件或位于可信链接目标。文件身份去重、真实读取、关闭和复验仍由 FileLoader 或 FileBatchLoader 完成；文件格式权限也由来源装配校验。宿主已经取得名称快照时可使用 ExpandNames，需要直接枚举目录时使用下面的 DirectorySource；二者都不自动监听或执行 imports。

## 受控目录枚举与集合复验

DirectorySource 借用已打开的 `os.Root` 和不可变 FilePattern，固定缺失策略与目录读取次数。它只枚举模式指定的一个目录，实际关闭目录后再匹配和交付快照：

```go
pattern, err := naml.NewFilePattern("config/*.yml", naml.PatternOptions{})
if err != nil {
    return err
}
source, err := naml.NewDirectorySource(root, pattern, naml.DirectoryOptions{
    Optional: true,
    ReadCalls: 65536,
})
if err != nil {
    return err
}
snapshot, err := source.Scan(ctx)
if err != nil {
    return err
}
paths := snapshot.Paths()
if err := source.Revalidate(ctx, snapshot); err != nil {
    return err
}
```

目录通过相同的非阻塞根内打开入口取得，随后检查实际句柄必须为目录；普通文件或 FIFO 不能作为枚举目录。相对链接可指向根内目录，绝对链接及越界拒绝，损坏链接不能伪装可选缺失。平台支持范围与 FileLoader 相同，root 始终由宿主在全部使用结束后关闭。

每次调用 `Readdirnames(1)` 只取一个名称，不请求目录项元数据，避免元数据取得失败时底层跳过该名称。DirectoryOptions.ReadCalls 为0使用65536，负值拒绝；计入每次真实名称读取入口调用，包括最终 EOF 探测，不等于内核系统调用次数。标准库可以内部缓冲目录项，组件只保留预算内的名称，不承诺底层缓冲或 RSS 上限。

全部名称立即计入 FilePattern 的 Entries 和 NameBytes，包括隐藏或未命中项；名称编码、控制字符和单项长度也立即检查。最多多取得一个名称用于判定超限，超额名称不进入候选。只有明确 EOF 才算枚举完成；额度耗尽、异常读取结果或其它读取错误不交付部分列表。真实目录句柄关闭后，名称再按同一 PatternOptions 匹配、排序并检查 Matches、PathBytes、Work。

一次枚举前后会比较目录句柄以及声明路径的实际身份、模式、大小和修改时刻；已知的替换、路径消失或枚举期间变化返回 SourceChanged。元数据一致不等于文件系统事务，不能排除并发修改后恢复元数据、特殊文件系统不提供有效变化证据或返回后的变化。需要稳定发布时，宿主仍须使用受控写入及候选复验协议。

Optional 默认为 false：目录不存在或零命中返回 Missing。设为 true 时返回明确的成功快照，DirectoryReport.MissingDirectory 区分目录不存在与存在但没有命中；前者 ReadCalls 为0，存在的空目录仍需一次 EOF 调用。Optional 不放宽权限、链接、类型、编码、容量或关闭错误。

DirectorySnapshot.Paths 返回独立有序路径，Report 提供 ReadCalls、MissingDirectory 和嵌套的 PatternReport。结果不检查命中项的类型或正文，命中目录、FIFO、损坏链接等仍需要后续 FileLoader/FileBatchLoader 裁决。每轮成本独立，不提供多个目录之间的累计预算或后台监听。

Revalidate 只接受同一 DirectorySource 的快照，重新完整枚举并比较目录存在性、实际身份、模式和有序命中路径。新增或删除命中、目录身份替换或原缺失目录出现会拒绝；非命中名称变化以及已有文件正文变化允许，因为它们没有改变目录选择。**目录集合复验不能替代文件身份与内容复验**，来源发布应同时复核目录快照和实际 FileEvidence。

取消在操作及读取前后观察，不能强行中断已经进入的内核 I/O。panic/Goexit 保持原语义，已经取得的目录由当前调用完成关闭；关闭责任包含标准库为枚举持有的辅助资源。CloseFailed 表示 `os.File.Close` 返回失败，不扩展标准库没有暴露的错误。失败不交付快照，并用 errors.Join 保留同时存在的首要错误。

扫描、集合复验和关闭失败分别使用有限事件门禁，不输出目录、名称、身份或底层错误。目录关闭先于匹配和终态日志；同步日志等待期间仍保留 API 调用责任，不持共享目录控制锁。

## 严格 imports 声明计划

ImportPlanner 解释已求值的 `yml.imports`，冻结声明顺序、缺失策略、文件模式与远端描述。宿主在解释配置前决定允许的来源类型：

```go
planner, err := naml.NewImportPlanner("config", naml.ImportPolicy{
    AllowFiles: true,
    AllowNacos: false,
}, naml.ImportOptions{})
if err != nil {
    return err
}
plan, err := planner.Parse(ctx, map[string]any{
    "yml": map[string]any{
        "imports": []any{
            "file:common.yml",
            "optional:file:overrides-*.toml",
        },
    },
})
if err != nil {
    return err
}
for _, entry := range plan.Entries() {
    pattern := entry.Pattern() // 固定为 config 下的根内模式。
    _ = pattern
}
```

base 使用规范的 `/` 相对目录，根目录写 `.`；最多4096字节，绝对、父级、重复分隔符、通配符、反斜杠、冒号、无效 UTF-8 和控制字符拒绝。它是逻辑基目录，实际文件权限仍须由宿主固定的 `os.Root` 提供。ImportPolicy 零值允许空计划，但拒绝任何来源条目；允许 Nacos 只表示接受中性描述，不授予服务地址、凭据、namespace、group 或 data_id 的访问权限。远端适配器仍须执行自己的访问策略。

字符串支持裸文件路径、`file:path`、`optional:file:path`、`nacos:data_id`、`optional:nacos:data_id`，前后空白裁剪，前缀区分大小写。映射写法必须显式声明布尔 `optional`：

```yaml
yml:
  imports:
    - file: defaults.yml
      optional: false
    - nacos: service-config
      optional: true
      group: APPLICATION
      file_extension: toml
```

映射只能含 `file`、`optional`，或 `nacos`、`optional`、可选的 `group`、`file_extension`；file 与 nacos 必须恰有一个。未知字段、空名称、非字符串材料和内部控制字符拒绝，optional 只允许明确缺失，不能放宽权限、格式、编码、容量或已取得内容的校验。

文件声明在拼接前必须已是规范相对路径，不自动 Clean、展开 shell、执行命令或读环境。冒号协议和不支持的格式即使 optional 也拒绝；只有文件名允许 `*`、`?`，规则与 FilePattern 一致。yaml/yml/json/toml 扩展名忽略大小写，无扩展名默认 YAML；单独的前导点是隐藏文件名的一部分。远端 `file_extension` 也只允许上述格式；未声明时 Entry.Format 返回空值，由适配器决定，解析器不从 data_id 猜测。Remote 显式提供裁剪后的 data_id、group 和保留大小写的扩展名，未指定 group 或扩展名返回空串。

Parse 只读取 yml.imports，不遍历其它业务字段、不执行表达式。缺少 yml 或 imports 为成功空计划；存在的 yml 必须是非 nil `map[string]any`，imports 必须是非 nil `[]any`，空切片合法。输入调用期间不可修改。若导入名称依赖配置或环境，应先用 ResolveSelected 或 ResolveSelectedOverlaid 求值 yml 及其依赖，再显式交给 Parse。正文中的权限或预算字段不能改变构造策略。

| 容量 | 默认值 | 计费范围 |
| --- | --- | --- |
| Declarations | 128 | 全部声明，包括可选项与重复项 |
| Patterns | 64 | 含通配符的文件声明 |
| TextBytes | 512KiB | 所有原始字符串值，包括前缀和裁剪前空白；固定字段名不计入 |
| PathBytes | 512KiB | 拼接基目录后的全部逻辑文件模式 |
| Pattern | PatternOptions 默认值 | 冻结到每个文件模式，后续每次匹配独立计费 |

各零值独立采用默认，负值拒绝；每个原始字符串值和最终文件模式最多4096字节。声明数在分配条目前检查，原始文本在裁剪/复制前检查，完整路径在拼接前检查。Report 提供对应四项累计成本，不能当作文件内容、目录枚举或远端读取成本。失败不交付已完成前缀；声明错误通过 ConfigError.Path 显式提供固定的 yml.imports 索引，普通错误和日志不包含材料。

Entries 返回独立切片，Entry 的模式不可变。声明不去重、不全局排序；各通配组应在原声明位置按 FilePattern 自然排序展开，真实文件身份去重由实际读取层完成。重复声明不能借语法解析成功绕过读取时的身份约束。计划与条目的默认格式化不展开材料，解析器有固定有限的拒绝、恢复和完整完成事件；取消、panic/Goexit 及同步日志等待均保留当前调用责任。

ImportPlanner 不访问文件或网络，不验证导入正文、不递归导入、不自动合并来源，也不创建 watch。本地完整装配由下面的 FileImportLoader 执行；远端适配器仍须独立取得受限文档。

## 本地 imports 装配与交付前复验

FileImportLoader 接收宿主显式给出的基线文件和冻结的本地导入计划。基线先加载，各导入组在原声明位置自然排序展开，全部文件共用同一份单文档及累计容量：

```go
loader, err := naml.NewFileImportLoader(root, []naml.FileInput{
    {Path: "config/application.yml", Format: naml.YAMLSource},
}, plan, naml.FileImportOptions{})
if err != nil {
    return err
}
candidate, err := loader.Load(ctx)
if err != nil {
    return err
}
tree := candidate.Document().Tree()
// 求值、绑定及业务校验在宿主私有候选内继续进行。
_ = tree
if err := loader.Revalidate(ctx, candidate); err != nil {
    return err
}
```

root 借用与平台范围沿用 FileLoader，所有取得的文件和目录句柄均由当前调用真实关闭。base 至少包含一项显式声明，初始化时复制；导入计划只能包含本地文件条目，任何 Nacos 条目即使 optional 也在构造时返回 Unsupported。没有隐式远端跳过、网络连接或来源类型权限提升。

**声明计划是宿主显式传入的固定输入。** 加载器不从 base 正文重新解释 yml.imports、不自动选 profile，也不声称旧计划与新读到的主文档天然一致。若计划来自一次引导读取，宿主须保持那次引导证据有效，并在接受最终候选前复核；或者通过受控写入保障整个引导和装配阶段。它没有完整配置引导、远端适配或运行态发布权。

每轮先展开所有通配组，随后才打开文件。基线与精确导入预先占用 Sources/NameBytes，包含明确可选但缺失的路径；通配实际命中继续累计，组内名单全部通过预算和格式校验后才进入读取阶段。无命中的可选通配组保留目录观察而不占文件槽位。展开阶段失败可能先于基线文件错误返回，不返回部分展开清单。

通配组的每个实际文件名都独立确定格式，无扩展名为 YAML；例如 `config*` 可按各命中后缀分别加载 JSON、YAML 或 TOML，未知后缀在文件打开前拒绝。Entry.Format 描述声明自身的格式，不能代替无扩展名通配组中每个实际名称的格式裁决。精确导入的 optional 允许明确缺失；通配组一旦命中文件，该文件随后消失仍失败，不能用 optional 缩小已选择的来源集合。

文件按基线和展开后的声明顺序读取。每份打开前裁决剩余 SourceBytes、ReadCalls、节点和语法等预算；覆盖不退还成本。每份真实关闭后，按物理身份拒绝与基线或此前导入重复的文件，路径别名、硬链接和符号链接都不能重复参与优先级；相同正文但不同物理文件仍是独立来源。

导入文档根部不得包含 `yml`、`nacos` 或 `secret_providers`，即使该值为 null、空映射或随后会被覆盖也返回 Denied。此门禁在读取下一文件前执行，不允许递归导入或由导入正文改写加载控制段。基线文档可以包含这些字段，但不会由本加载器执行它们。任何读取、关闭、解码、权限或合并失败停止后续文件读取，全部实际来源缺失返回 Missing。

FileImportOptions.Load 固定 Decode 与 Merge 容量；其中 Sources 和 NameBytes 除实际来源外还计入精确缺失路径，Document.Report 仍只报告实际文档成本。DirectoryReadCalls 每个通配组每轮默认65536，其它名称、匹配和工作预算来自该组冻结的 FilePattern；没有另设跨目录累计限额，组数由导入声明计划限制。同一目录被多个组引用时分别枚举、计费及复验。

Load 在合并后自动重新读取并关闭所有实际文件、复核精确缺失，再完整扫描各通配组，检查目录身份/模式、存在性和有序命中集合；全部通过才返回 ImportedFiles。获取阶段与交付前复验分别使用独立的累计文件预算，因此完整成功 Load 最多进行两轮预算内读取和两轮目录扫描。显式 Revalidate 再独立执行一轮。复验不重新解析正文，不重选新文件；文件内容改变、原缺失路径出现或集合变化都拒绝，非命中目录项变化按 DirectorySource 合同允许。

ImportedFiles.Document 提供不可变合并文档，Evidence 与 MissingPaths 显式提供独立切片。Sources 将实际来源 ID 映射到 ImportIndex 和 MatchIndex：基线两项均为-1，精确导入 MatchIndex 为0，通配组按自然顺序从0开始；缺失项不占实际来源 ID。默认格式化和事件不输出文件、正文或证据。加载和显式复验各有有限的失败、恢复及完整终态事件，内部解码/合并成功不代表整体已经通过复验。

这些观察不是文件系统事务，不能保证返回后的文件不变或排除修改后恢复全部可见证据。最终发布仍由宿主在业务校验后控制。取消在同步操作边界检查，不强行结束已经进入的内核 I/O；panic/Goexit、真实 Close 和日志等待继续保留当前调用责任。

## 分阶段配置引导

FileConfigLoader 将主文件/profile、环境覆盖、引导字段求值、imports、完整求值和来源复验连接成一个启动候选流程。Prepare 只取得引导来源；宿主可以选择必要字段，随后 Finish 按同次证据的计划完成候选：

```go
loader, err := naml.NewFileConfigLoader(root, environment, naml.FileConfigOptions{
    Source: naml.ProfileLoadOptions{
        Base: naml.FileInput{Path: "config/application.yml", Format: naml.YAMLSource},
        Profile: naml.ProfileOptions{Mode: naml.ProfileDisabled},
    },
    ImportPolicy: naml.ImportPolicy{AllowFiles: true},
})
if err != nil {
    return err
}
prepared, err := loader.Prepare(ctx)
if err != nil {
    return err
}
bootstrap, err := prepared.Select(ctx, []string{"application.name"})
if err != nil {
    return err
}
_ = bootstrap // 仅在宿主需要时显式消费引导字段。
candidate, err := prepared.Finish(ctx)
if err != nil {
    return err
}
tree := candidate.Resolution().Tree()
_ = tree // 在私有目标中绑定和执行业务校验。
if err := loader.Revalidate(ctx, candidate); err != nil {
    return err
}
```

不需要中途选择字段时可调用 `loader.Load(ctx)`，它连续执行一次新的 Prepare 和 Finish。每次 Prepare 是新的引导观察；PreparedFileConfig 的声明和证据始终固定。**本入口构造启动候选，不自动为运行中的应用授权热更新。** 宿主若重新 Prepare 或 Load，仍须在应用层执行已冻结来源、名称、连接、信任与资源变更合同，不能据新候选有效就认为旧应用允许采用新 imports。

构造时固定同一 Environment、ProfileOptions、ImportPolicy、ImportOptions、OverlayOptions、Resolver Options 和读取预算，带可变容器的选项由相应组件复制。profile 名称只按固定环境或显式模式选一次，nil 环境为空。ImportPolicy 零值禁止非空导入，缺少 yml/imports 仍合法。DirectoryReadCalls 负值构造即拒绝。

Prepare 的顺序是：读取必需主文件并裁决唯一 profile → 在私有树施加环境覆盖 → 仅求值 yml 及其实际依赖 → 严格解释 imports → 冻结来源计划 → 复验全部引导文件和缺失 profile 候选。导入路径基于主文件的根内目录；声明数在选择性求值前检查。缺少 yml 时直接形成空导入计划。Prepare 不读取导入来源，也不要求尚未选择的业务引用已经可用，因此业务值可以由后续导入提供。

启用 `ImportPolicy.AllowNacos` 且提供 `FileConfigOptions.RemoteImports` 后，`Finish` 在复验引导证据后通过宿主读取同一计划的远端原文。远端文档与本地文件及通配组按原声明位置合并，共用来源数量、内容字节及解析节点预算。声明身份、明确格式、必需来源或控制段不满足时拒绝整个候选。宿主负责远端读取的连接、权限、传输预算与版本管理。`Revalidate` 和 `WatchPlan` 只处理文件及目录证据，远端材料的观察身份记录在 `SourceFingerprint`。

宿主在准备后才选择远端连接时，可使用 `PrepareRemote` 保留已授权但尚未绑定适配器的声明，按需用 `PrependRemoteImports` 加入同次引导的前置声明，在 `FinishRemote` 绑定实际读取能力。前置声明占用原有总预算。有远端声明时，准备成功仍须提供读取能力才可完成候选。

Prepared.Select 在同一私有引导树上执行选择性求值，完整输入结构仍受 Resolver 限额约束，未请求部分不是完整业务配置。环境覆盖的字面量身份在选择和完成阶段都保留；环境值中的 `${...}` 不会被再次执行。Select 不重新读取文件，不能代替 Finish 的来源资格检查。Prepared.Imports 显式提供不可变计划，不允许替换内部声明。

需要读取可选控制字段时，使用 `Prepared.SelectPresent(ctx, []string{"yml", "nacos", "secret_providers"})`。它仅省略本身不存在的请求，显式 `null` 仍保留，存在字段的语法、权限、类型或缺失依赖仍会使整次选择失败。所有请求路径先完整校验，沿用4096项/2MiB路径预算；即使全部缺失，完整输入树仍接受结构和容量检查。它同样不读取导入文件，也不授予新来源权限。原 Select 对缺失请求继续返回 Unresolved。

宿主需要先判断可选组件的启用状态时，`Prepared.Children(ctx, path)`可只枚举**原始引导树**中对象的直接键名，不执行该对象或子字段的表达式、环境回退及类型提示。返回独立且按字节排序的`[]string`和存在标记：缺失为false，空对象为true和空列表，null、数组或标量返回Binding。路径采用现有严格语法，空路径表示根，最多4096字节；返回最多4096个名称，名称原文合计最多2MiB。名称可能是敏感元数据，由宿主保护，日志不输出这些名称。JSONHint将来可能生成的对象在这一步仍是原始字符串，不被当作现有子项。

`protected, err := prepared.Protect(ctx, paths)`返回同次准备的派生句柄，为指定子树追加解释保护。受保护字符串保持原样，不检查或执行表达式，也不应用该子树内的String/Scalar/JSON/Resolve等类型提示；容器和原生值类型保持不变。子字段提示不能解除这项保护。它与可被更具体子提示覆盖的普通LiteralHint是不同的显式宿主选择，既有LiteralHint语义保持不变。

保护集合只可追加，允许不存在的路径，重复规范路径合并；空路径保护整树，`a`不会保护兄弟`ab`。每次传入最多4096条路径、原文合计2MiB，每条最多4096字节；与已有保护合并后仍最多4096个规范路径、合计2MiB。原准备句柄、loader、环境和类型提示映射不被修改，可并发派生不同的有限保护集合。

派生句柄的Select、SelectPresent和Finish使用同一个保护集合。全树输入类型、深度、节点、文本和访问额度仍检查，原本不能表示的结构不会因保护而合法。保护不添加环境或文件权限，不改变已经解析的imports，不跳过Finish的实际来源读取及前后复验；即使保护yml字段，也不撤销此前固定的导入计划。它不能让来源已变化的准备结果重新获得资格。构造派生句柄不执行文件I/O，日志仍由原调用同步承担；取消或异常不交付部分键名或半个保护计划。

宿主确认字段用途后，可通过`Prepared.WithHints(ctx, map[string]ValueHint)`派生追加或替换提示的准备句柄，供同一轮Select、SelectPresent和Finish使用。新输入与合并后的完整提示分别接受4096项/2MiB预算，规范后重复的输入路径拒绝；同一规范路径的新提示可以替换旧提示。该操作不修改原句柄、环境、来源计划或证据，也不能解除任何Protect根：即使为受保护子字段明确设置ResolveHint，仍保持原文和类型。它同样不能解除全局禁用表达式或环境字面量身份，只有未被这些边界阻止的字段才按新提示解释。

Finish 首先复验原主文件/profile证据；已知变化时不继续访问旧声明的导入来源。随后通过 FileImportLoader 完整装配并复验，再把实际重读的基线逐槽与准备阶段比较：存在/缺失、路径、物理身份、模式、长度、修改时刻和原文摘要都必须一致。这个比较覆盖入口复验与实际重读之间的变化，不允许旧 imports 计划搭配新主文档；同正文换 inode 仍是变化，新 profile 候选出现也拒绝。变化后需由宿主重新开始一次完整 Prepare，组件不自动切换到新计划。

基线一致后，最终合并树再次施加同一固定环境覆盖，再完整求值表达式及类型提示。因此优先级为主文件、profile、声明位置上的本地 imports、环境覆盖；最终引用看到这一完整优先级。完整求值后先计算有界值指纹和文件观察指纹、构造有界观察计划，再复验所有文件、精确缺失和目录集合，成功才交付 FileConfig。绑定、业务校验和实际资源应用由宿主继续负责，之后仍可显式 Revalidate。

Source.Load 的累计文件预算在每个读取/复验阶段独立使用，不把多阶段总工作隐藏在一次文档报告中：Prepare 包含一轮基线获取和一轮基线复验；Finish 包含一轮原基线复验、FileImportLoader 的完整获取与复验，以及最终求值后的完整复验。完整 Load 因而最多读取三轮基线加三轮完整来源。目录在 FileImportLoader 获取、其交付前复验及最终复验中分别扫描；缺失路径也每轮重新核对。Fingerprint 的输出/节点/深度/排序预算独立约束最终值编码，Observation 的字节/条目预算独立约束文件观察编码，WatchPlan 的条目/路径预算约束宿主可取得的观察需求；Overlay 与 Resolver 的树预算分别覆盖各自每次调用，不承诺整个流程只复制一棵树或满足总 RSS 上限。

DisableOverlay 仅关闭环境结构覆盖：仍构造并校验 OverlayOptions，并对空环境执行其树结构门禁；环境回退另由 Resolve.DisableEnvironment 控制。最终环境源名通过 EnvironmentOrigins 显式取得，Document 保留覆盖/求值前的合并树及文件来源历史，Resolution 才是完整最终值及依赖结果，Sources 提供实际导入位置。这些返回入口复制可变容器，默认格式化与日志不展开材料。

准备、完成、显式复验有独立有限事件；内部阶段成功不代表完整候选成功。错误、取消、panic/Goexit 和同步日志阻塞均保留真实文件关闭及调用责任。读取证据仍不是文件系统事务，不能阻止返回后的变化；本入口没有后台 watch、自动重载、密钥轮换、运行态发布或跨资源原子应用能力。

## 有界最终值指纹

Fingerprinter 对 Resolver 交付的不可变完整结果生成确定 JSON 字节的 SHA-256。它供宿主比较最终配置值，不代替文件来源观察、签名、授权、业务配置版本或组件实际应用状态：

```go
fingerprinter, err := naml.NewFingerprinter(naml.FingerprintOptions{})
if err != nil {
    return err
}
identity, err := fingerprinter.Sum(ctx, resolution)
if err != nil {
    return err
}
digest := identity.Digest()
_ = digest // 仅在受控范围内比较，不输出为公开秘密指纹。
```

FileConfigLoader 自动使用 FileConfigOptions.Fingerprint，在最终环境覆盖和完整求值后计算；超额或取消不会交付 FileConfig。`candidate.Fingerprint()` 提供不可变结果，Report 只包含 Bytes、Nodes、SortWork，Digest 返回数组副本。值指纹不包含文件名、物理身份、格式、原文空白、注释或来源优先级记录；不同来源得到同一最终值可以有相同值身份，不能据此跳过来源复验。

编码使用紧凑 JSON，不带末尾换行：对象键按原始 UTF-8 字节升序，数组保留顺序；字符串只转义引号、反斜杠和 JSON 控制字符，保留其它 UTF-8，包括 `<`、`>`、`&`、U+2028 和 U+2029。不进行 Unicode 归一、HTML 转义或自定义序列化调用。整数使用十进制原值；浮点使用最短往返表示，零与绝对值在1e-5（含）至1e16（不含）之间使用十进制，其余使用指数；非指数整数形浮点保留 `.0`，负零为 `-0.0`。因此整数1与浮点1.0、正浮点零与负浮点零身份不同；同值的有符号/无符号整数编码相同。

这是一份组件值编码合同，未声明为通用 JSON canonicalization 标准或外部签名协议。指纹原像可能包含低熵凭据，摘要同样需要保护；默认格式化、结构化日志和完成事件不输出摘要。

| FingerprintOptions | 默认值 | 范围 |
| --- | --- | --- |
| Bytes | 32MiB | 全部编码字节，包括键、标点、转义和值 |
| Nodes | 100000 | 每个容器和标量；对象键不单独算节点 |
| Depth | 64 | 根为0，最多256；空值采用默认 |
| SortWork | 8Mi | 排序比较的保守字节跨度 |

各零值独立采用默认，负值或深度超过256拒绝。容器长度在分配排序键列表前检查，字符串按原文加引号的最低成本先裁决；实际转义继续计入字节预算。所有编码片段流式写入 SHA-256，单次调用复用4KiB临时块，不持有完整 JSON 输出。节点/深度门禁和键列表仍有自身内存成本，不能将4KiB写入块解释为总内存上限。

排序按每次比较的 `min(左右键字节数)+1` 计费，预算失败后停止材料比较。Go map 的枚举顺序会影响实际排序成本，因此 Report.SortWork 及靠近该上限的接受结果可能变化；最终键顺序和成功指纹不受影响。预算应按允许的工作规模配置，不把一次报告的排序成本当作该树今后的固定成本。

取消在逐节点、排序比较、每1024个字符串扫描字节及每个写入块边界检查。失败不交付部分摘要，panic/Goexit 保持原语义；完成、拒绝和恢复有固定有限门禁，终态日志等待期间调用仍未返回。指纹计算不读取来源或发布应用状态。

## 有界来源观察指纹

SourceFingerprinter 对 FileImportLoader 已交付的不可变观察生成 SHA-256，不重新访问文件或目录。FileConfigLoader 自动按 FileConfigOptions.Observation 计算，并在最后一次来源复验成功后随候选交付；`candidate.SourceFingerprint()` 取得该结果。宿主单独装配 ImportedFiles 时，也可显式使用：

```go
observer, err := naml.NewSourceFingerprinter(naml.ObservationOptions{})
if err != nil {
    return err
}
identity, err := observer.Sum(ctx, imported)
if err != nil {
    return err
}
digest := identity.Digest()
_ = digest // 只比较已取得的观察，当前有效性仍须通过来源复验取得。
```

值身份与文件观察身份分别比较。相同最终值可以来自不同文件；空白或注释变化、同正文换 inode、文件模式或修改时刻变化、可选文件出现、目录身份或模式变化、命中集合变化都会改变观察身份。仅改变环境覆盖可以改变值身份，同时保持文件观察身份不变。

观察材料包括有序文件计划及基线数量、根内路径、声明格式、optional 策略、存在性、实际来源的声明/匹配位置；存在文件还包含设备、inode、模式、长度、修改时刻和原文摘要。各导入声明保留路径、格式和匹配策略，目录组还包括缺失状态、存在目录的设备/inode/模式及自然排序后的完整命中路径。目录 size/mtime、非命中项及扫描工作计数不参与身份，因为目录复验允许非命中变化。

远端导入观察还记录位置、文档标识、声明分组和格式及存在性。已取得的文档记录最终分组、格式、宿主版本和原文字节摘要。编码有独立域前缀，数量与字符串长度使用固定大端8字节，布尔标志使用一个字节，沿用已冻结的观察顺序。摘要仅用于本组件对账，宿主仍须按各来源的权限和复验协议确认当前有效性，并遵守资源变更合同。

| ObservationOptions | 默认值 | 范围 |
| --- | --- | --- |
| Bytes | 4MiB | 全部路径、身份、摘要、长度、位置和标志编码字节 |
| Entries | 4096 | 每个文件计划槽位、导入声明组及目录命中路径 |

各零值采用默认，负值拒绝。缺失和零命中声明仍计费，已有候选的读取成本不会被编码预算替代。编码流式写入 SHA-256，复用4KiB写入块；逐条及逐块检查取消，超额或取消不交付部分摘要。Report 仅给出 Bytes、Entries，Digest 返回数组副本；默认格式化、结构化日志和完成事件不输出路径、元数据或摘要。摘要仍需在受控范围内使用，不用作签名或公开秘密指纹。拒绝、恢复和完成有固定有限事件，日志等待期间调用继续承担真实责任。

## 不可变来源观察计划

WatchPlanner 将 ImportedFiles 的文件与目录事实整理为只读 WatchPlan，供宿主确定监测需求。FileConfigLoader 自动使用 FileConfigOptions.WatchPlan，在最终来源复验前构造；预算失败不会交付 FileConfig。`candidate.WatchPlan()` 取得与候选同次的计划，独立装配则使用：

```go
planner, err := naml.NewWatchPlanner(naml.WatchPlanOptions{})
if err != nil {
    return err
}
plan, err := planner.Build(ctx, imported)
if err != nil {
    return err
}
files := plan.Files()
patterns := plan.Patterns()
_ = files
_ = patterns
```

Files 保留完整有序文件槽位，Input 给出根内路径、格式和 optional 策略，Evidence 非 nil 表示该轮实际取得文件，nil 表示当时明确缺失。Report.BaselineSlots 标出前面的基线槽位；FileConfig 的基线是主文件和所有 profile 格式候选，未命中候选仍存在于计划，以便后续发现新文件造成的选择歧义。当前通配命中的文件也在 Files 中，顺序与装配一致；它们不是可忽略读取失败的可选文件。

Patterns 按原 imports 顺序保留全部通配声明，包括零命中与缺失目录。ImportIndex 是原声明位置，Path 和 Optional 给出原策略，Snapshot 给出同次有序命中路径和 MissingDirectory。精确文件声明已由 Files 覆盖。只观察当时存在的文件不足以发现后续新增命中、可选文件出现或目录恢复，因此宿主必须同时处理这些缺失和模式需求。

| WatchPlanOptions | 默认值 | 范围 |
| --- | --- | --- |
| Entries | 4096 | 每个文件槽位、通配声明及目录命中路径 |
| PathBytes | 4MiB | 上述各条目的路径原字节总和，重复出现也计费 |

各零值独立采用默认，负值拒绝；分配文件槽位容器前先检查最低条目成本，随后逐条检查取消和两类预算。Report 只含需求规模，不能解释为已安装监听器的资源数量。Files、Patterns、Snapshot.Paths 返回独立切片，嵌套证据和目录快照不可变；默认格式化与日志不展开材料。

Build 不重新扫描文件系统，不保留配置树、os.Root 或监听句柄；文件已经变化后仍可从旧候选取得同一观察需求。它不选择最近存在的父目录、不解析符号链接别名、不添加外部依赖、不安装监听或启动循环，也不授权新 imports 或应用热更新。宿主仍需在受信根范围内建立有界监听、处理事件丢失及缺失目录恢复，并通过完整装配/来源复验取得可用候选；仅比较值指纹或收到一个变更事件不能代替这些步骤。

## 根内来源事件关联

NewWatchFilter(plan, options) 固定完整 WatchPlan，Matches(ctx, paths) 仅做内存判断。输入必须是对应受信根内以斜杠分段的规范逻辑路径，`.` 表示根。过滤器不自动把操作系统绝对路径、符号链接目标或其它根的同名路径转换成已授权材料；这些转换及别名覆盖由监听适配器负责。不能证明映射完整时应直接要求全量重扫。

事件与任意文件槽位相同，或是其目录祖先时相关；模式目录自身/祖先、同目录内新的通配命中也相关。目录前缀按完整分段比较，`cfg-other` 不会因 `cfg` 被观察而命中。文件名复用 FilePattern 的 Unicode 问号、星号及隐藏文件规则；不以当前命中集合限制后续新增。目录自身事件保守要求重扫，即使它可能只源于无关项变化。

返回 true 只说明需要重新装配，不能证明内容已变或资源可应用；空路径批次同样保守返回 true。false 仅适用于已经完整提供相关逻辑路径的事件。后端事件丢失、未知事件种类、监听故障和路径映射不确定必须绕过路径过滤要求重扫，不能用一个无关路径或空结果掩盖未知变化。**Matches 返回错误时也必须保守重扫，不能把同时返回的 false 当作无关。**

| WatchFilterOptions | 默认值 | 范围 |
| --- | --- | --- |
| Paths | 64 | 单批事件携带的路径数量 |
| PathBytes | 64KiB | 全部输入路径原字节；单路径最多4096字节 |
| Work | 8Mi | 全批路径比较跨度与文件名匹配状态步 |

各零值独立采用默认，负值拒绝。整批路径先校验：绝对路径、空路径、父级跳转、重复分隔符、反斜杠、控制字符及非法 UTF-8 拒绝；前面已命中也不会掩盖后面的非法材料。工作预算由整批所有文件和模式共享，逐次比较检查取消。根事件和空批次仍服从取消门禁。

创建、固定类别拒绝/恢复和相关事件通过有限来源记录，日志不输出路径或模式；无关事件不重复输出成功记录。panic/Goexit 保持原语义，终态日志返回前本次调用仍未完成。过滤器不读取来源、安装监听、合并事件、确认重扫或发布应用配置。

## 有界重扫信号与确认

WatchInbox 为一个宿主观察控制器合并事件，固定一个唤醒槽及有限原因，不排队保留路径，也不创建 goroutine。Notify 接受 WatchChanged、WatchRescan 或 WatchBackendError；状态和序号先于日志更新，真实日志等待不会阻塞 Snapshot 或其它状态转换。普通变化记录 INFO，重扫信号 WARN，后端故障 ERROR，同一原因限频并保留抑制次数。

控制器等待 Wake 后，先取得 Snapshot 票据，再进行完整来源装配和复验。只有重扫完整成功才调用 Acknowledge；失败时保留待处理状态，由宿主以有界退避再次处理。读取 Wake 只消费提示，不确认状态；控制器应查询 Snapshot，不把 channel 是否为空作为来源已稳定的依据。确认不表示资源已应用或监听后端恢复健康。

```go
inbox := naml.NewWatchInbox()
// 监听适配器在收到相关事件后记录固定原因，不传入原始路径或错误正文。
if err := inbox.Notify(naml.WatchChanged); err != nil {
    return err
}
for {
    notice := inbox.Snapshot()
    if !notice.Report().Pending {
        break
    }
    candidate, err := loader.Load(ctx)
    if err != nil {
        return err
    }
    if !inbox.Acknowledge(notice) {
        continue
    }
    _ = candidate // 继续宿主的来源授权、绑定、业务校验与资源应用合同。
}
```

WatchNotice 的确认身份封装在不可变票据中，Report 只给出副本。Acknowledge 在同一锁下检查实例、待处理状态和序号，再清除已处理原因；重扫期间任何新通知都会使旧确认失败，并保留唤醒。不同实例、空票据或重复确认不能清除状态。并发物理日志顺序可能不同，owner_id 和 state_sequence 表达状态顺序；信号确认日志只说明补读完成，不记录为后端或应用恢复。

序号不回绕。达到 uint64 最大值之后再次 Notify 时返回 Limit，同时永久保留 Pending/Rescan/Exhausted，任何票据都不能解除；宿主必须重建观察控制器并完成新的来源观察，不能继续依赖已耗尽实例确认事件。错误原因或未初始化实例返回 Invalid，不保留非法原因。

Wake 的 channel 不关闭；控制器生命周期和退出由宿主 context 决定。WatchInbox 没有实际监听句柄，因此不提供 Close，也不负责取消宿主任务、重扫退避或应用发布。单个控制器可以采用合并提示，多个消费方需要宿主另行协调。监听后端丢事件、未知事件或路径映射不确定时应显式 Notify(WatchRescan)，不通过不完整的路径过滤冒充无变化。

## 受管完整来源轮询

StartFileWatcher 借用固定 FileConfigLoader 和已经取得的 FileConfig，以唯一循环定期复验全部文件、可选缺失与目录匹配集合。它复用 os.Root 的实际访问约束，不把监听路径转换成环境绝对路径，也不依赖操作系统原生文件事件。初始化先完整复验候选，成功后才启动循环，并保留一次 WatchRescan 供宿主补读观察启动窗口：

```go
watcher, err := naml.StartFileWatcher(ctx, loader, candidate, naml.FileWatcherOptions{
    Interval:     time.Second,
    CheckTimeout: 5 * time.Second,
})
if err != nil {
    return err
}
inbox := watcher.Inbox()
_ = inbox // 由宿主控制器等待 Wake、取得票据并完成全量补读。
// 停机时使用宿主提供的独立等待期限，不能在尚未排干时关闭借入 root。
if err := watcher.Shutdown(shutdownContext); err != nil {
    return err
}
```

Interval 零值采用1秒，至少10毫秒；CheckTimeout 零值采用5秒，负值拒绝。每轮真实读取及日志完成后再等待 Interval，慢扫描不会堆积新的扫描任务。每轮独立使用原来源读取预算和 CheckTimeout；期限只作用于可取消边界，无法即时截断尚未返回的系统调用或同步日志。初始化和显式 Reconcile 使用各自调用者的 context。支持的文件系统平台和链接边界与 FileLoader 相同。

已知来源变化或原文件缺失产生 WatchChanged；期限及容量耗尽产生 WARN 的 WatchRescan；类型、读取、权限及其它真实取得失败产生 WatchBackendError。持续失败按有限原因合并信号，序号仍继续推进。周期成功不会自动确认 Inbox，也不会加载新配置或应用资源。轮询只能核对各次完整观察，不能保证记录两次扫描之间发生又消失的全部事件，不提供文件系统事务或持续不变保证。

宿主的补读顺序是：先取 Inbox.Snapshot → 用固定 loader 完整 Load → 执行宿主已冻结的来源/信任/连接/资源变更合同 → Reconcile(ctx, next) → Acknowledge 原票据。Reconcile 只切换观察基线，不能代替业务绑定、业务校验或资源应用；新候选合法不自动授予采用新 imports 的权限。确认失败表示期间另有事件，须继续完整补读并按宿主策略退避。不得因为新旧值指纹相同而跳过来源观察对账。

每个实例最多一个周期扫描和一个受理中的 Reconcile。后者先锁外完整复验，再检查上下文及停止门禁，最后发布新观察基线；任何失败保持原基线。Revision 只在成功切换时递增，达到 uint64 上限后拒绝后续切换，不能回绕。周期扫描持有其开始时的候选，结果返回时若基线已替换就丢弃，不覆盖新状态。已取得通知资格后到真正发送信号之间可能再发生切换，迟到信号会保守要求额外重扫，不清除新信号或改变应用状态。

StopAdmission 立即关闭切换准入并请求周期取消，本身不等待日志。父 context 取消同样停止观察；已经受理的 Reconcile 保持调用方的 context 和真实执行责任，停止后不能发布新基线。Wait 等周期循环、在途切换和其终态日志全部结束；Shutdown 组合停止与等待。等待期限到达不释放仍在读取的名额或根句柄，可再次 Wait；等待错误的同步日志也可能延长方法返回。关闭不调用宿主的 root.Close，所有其它借用者也须结束后才可关闭根。

Snapshot 给出 OwnerID、Revision、Checks、Discarded、StopRequested、Closed、InFlight、ReconcilePending、LastCheckOK、Reason、Failed，均不包含来源材料。Checks/Discarded 饱和计数。LastCheckOK 仅表示当前基线最近完成的复验，不能作为现时写入授权；StopRequested 不等于 Closed。worker 的 panic/Goexit 转为明确失败并保留后端重扫信号，不自动重启。Wait 返回 ErrFileWatcherExited 时真实排干已经完成，Closed 为 true；与仅等待到期而尚未排干的错误不同。

启动、准入关闭、真实完成、基线切换、失败及恢复通过 naml 固定来源日志记录，状态锁不跨来源 I/O 或日志输出。state_sequence 表示生命周期顺序，物理日志可能因并发等待而先后不同。原始路径、配置、摘要及异常正文不进入日志。观察器没有自动绑定、运行态发布、跨资源原子替换或原生事件历史能力。

## 有序文档合并

`NewMerger()` 冻结合并预算，`Merge()` 接受宿主已取得并严格解码的 `DocumentSource` 切片。顺序就是优先级；JSON、YAML 和 TOML 可混用。来源名称只作为记录，不因看起来像文件名或 URL 而触发访问：

```go
merger, err := naml.NewMerger(naml.MergeOptions{})
if err != nil {
    return err
}
merged, err := merger.Merge(ctx, []naml.DocumentSource{
    {
        Name:     "base",
        Document: baseDocument,
    },
    {
        Name:     "override",
        Document: overrideDocument,
    },
})
if err != nil {
    return err
}
candidate, err := resolver.Resolve(ctx, merged.Tree())
```

必须提供至少一份完整文档，nil 文档和缺失来源不能被忽略。每次从空映射开始，不继承上一轮已删除来源的字段。两个映射递归合并，空映射不清除已有映射字段；数组整体替换，其它类型变化也整体替换，null 是保留的显式值。表达式保持原样，在完整合并后由 Resolver 处理，因此 `${application.name}` 引用最终配置值。

`Sources()` 返回按本轮出现顺序编号的记录副本。重复名称和同一文档重复出现允许，各自计费并分配独立序号；名称须为非空 UTF-8，不含控制字符，最多4096字节，保留大小写和空白。记录的 `Name()`、`Digest()` 是显式材料访问入口，摘要保持原文 SHA-256，不代表文件身份、可信签名或已应用版本。

`Origins()` 返回有效路径的有序来源序号，空路径表示根。当前位置每次被访问都记入历史；映射深合并保留未覆盖子字段，数组或类型整体替换则删除旧后代的历史，并为新后代重新记录。它解释来源覆盖关系，不表示表达式实际依赖或最终业务值来自哪个环境变量；后两者由 Resolver 的结果提供。返回的树、记录和覆盖历史均与内部容器独立，默认格式化及单对象 slog 输出仅提供规模。

各 `MergeOptions` 字段为0时使用下表默认值，负值拒绝。整批解码报告与名称先通过预算检查，再构造合并候选。被覆盖的材料不退还输入成本，同一文档重复出现也重复计费；原始数字文本、YAML 别名展开及锚点名称沿用解码阶段报告，不能从最终小树推导较小成本。

| 限额 | 默认值 | 累计范围 |
| --- | --- | --- |
| Sources | 128 | 有序文档数量 |
| SourceBytes | 32MiB | 全部原文字节，包含空白和 BOM |
| ReadCalls | 65536 | 各文档实际 Reader 调用数，直接字节解码为0 |
| Nodes | 100000 | 全部输入节点，包含每份文档的根 |
| TextBytes | 32MiB | 全部解码报告的文本成本 |
| PathBytes | 32MiB | 全部输入节点路径字节 |
| SyntaxNodes | 100000 | YAML 语法回调与 TOML 预检单元，JSON 为0 |
| NameBytes | 512KiB | 全部来源名称字节 |

合并树和有效来源条目数均不超过累计输入节点数，最终路径规模不超过累计输入路径规模。单份文档的深度和单项文本界限仍由其解码器决定；合并器不提高这些界限，也不重新解释原文。`MergeReport` 区分累计输入、最终节点和来源条目数。

本入口接收已经解析的文档，因此不能限制宿主此前的读取、解析、持有分配或并发调用总量，也不承诺进程 RSS 上限。需要在获取多来源期间约束总成本的宿主，须在读取每份来源前管理共享预算。合并过程逐节点检查取消，任一失败不返回部分候选，已有结果保持不变。完成、拒绝和恢复使用固定日志来源，独立调用不持共享配置锁，返回仍包含终态日志责任。

## 按剩余预算装配来源

`NewSourceLoader()` 将借用 Reader、严格解码和有序合并串成一轮。`SourceLoadOptions.Decode` 固定每份来源上限，`Merge` 固定该轮总量；实际使用两者的较小值。每个来源须显式选择 `JSONSource`、`YAMLSource` 或 `TOMLSource`，不按名称或正文猜测，也不在失败后改用其它格式。

```go
loader, err := naml.NewSourceLoader(naml.SourceLoadOptions{})
if err != nil {
    return err
}
merged, err := loader.Load(ctx, []naml.SourceInput{
    {
        Name:   "base",
        Format: naml.YAMLSource,
        Reader: baseReader,
    },
    {
        Name:   "override",
        Format: naml.JSONSource,
        Reader: overrideReader,
    },
})
if err != nil {
    return err
}
candidate, err := resolver.Resolve(ctx, merged.Tree())
```

`baseReader`、`overrideReader` 由宿主提供和关闭。整批数量、名称、格式及 nil 入口先通过预检，之后才开始 Read。每份读取前扣除已成功来源的原文字节和真实 Read 次数，解码前同时收紧剩余节点、文本、路径及 YAML/TOML 语法预算；被覆盖材料仍累计收费。任一必需额度耗尽后不再启动下一份读取。文本或路径额度恰好为零时，不消耗该项的空映射仍可使用；JSON 不消耗语法额度，仅注释的 TOML 也可在零剩余语法额度下读取并返回空映射。

所有来源完成后才合并并返回。某份读取、格式或预算失败立即停止后续来源，不返回前面成功的部分配置，不保留上轮字段。已有 Reader 可能被部分消费，调用方不能将重试解释为自动回到原始位置；同一个 Reader 在列表中重复出现也会被顺序消费。原文超限只额外探测一字节，当前失败即结束整轮。`MergeReport.SourceReads` 记录全部成功来源的真实读取次数，包括 EOF 探测。

读取与解码沿用固定格式的事件来源，合并和整轮装配另有完成/拒绝/恢复事件。单份 `source_complete` 不表示整轮已完成；日志不输出来源名称、Reader、原文或底层错误。实际 Read 的 panic/Goexit 保持原语义，取消也须等待已经阻塞的 Read 返回。独立轮次可并发，但不得共享并发消费同一来源；每轮分别计费，宿主仍须限制并发轮数、外部 Reader 自身缓存和总内存。

SourceLoader 不打开文件、不取得关闭权、不展开 imports 或 profile，也不把合并树发布为运行态。它在本轮获取过程中约束自身保留和解析的材料，无法约束宿主在调用前已经打开、读取或缓存的资源。对文件、远端响应和需要期限的连接，宿主须先建立自身访问策略及生命周期，再借出 Reader。

## 表达式与权限

每个引用按以下顺序选择：

1. 确切配置路径，例如 `application.name` 或 `servers[0].port`；当前字段对自己的引用跳过这一项。
2. 原样环境名称。
3. 点号和连字符转下划线、ASCII 小写转大写后的环境名称。
4. 冒号后的默认值，允许嵌套引用和空默认值。

环境空字符串属于命中。明确命中的配置 null、数组或映射返回 Binding，不退回环境或默认值。整值引用保留布尔或数字类型，内嵌引用转为文本；普通默认文本和环境原值保持字符串，不隐式推断布尔或数字。浮点文本采用最短往返表示，绝对值在 `[1e-5, 1e16)` 使用十进制，整数形式附加 `.0`，其它非零值使用带符号的指数形式。

`$${name}`输出字面量`${name}`。环境值、已经解析的引用结果和转义结果不会再次作为表达式执行。
默认分支即使未采用也必须语法合法，但只有实际采用的分支才访问依赖或环境。
`${["ns::Reader::Find"]}`按原样名称引用配置；选择器双引号内的冒号、右大括号或`${...}`都是静态键正文，
不会变成默认分支、表达式终点或动态名称。双引号之外的`${${NAME}}`等动态名称仍拒绝。
实际配置依赖成环返回Cycle。字段键默认拒绝点号和方括号，显式AllowLiteralKeys时保持原样；控制字符和空键始终拒绝。引用原文与规范路径最多4096字节、128段，
数组索引必须非负且在当前平台int范围内。引用首尾空白被去除，裸路径内部ASCII空白或控制字符拒绝。

`RestrictFallback()` 生成共享不可变值的新环境快照，参数是允许查询的确切名称。空名单禁止全部查询；原样候选未获授权时立即返回 Denied，即使它不存在，也不能绕过权限尝试规范化名称或默认值。配置树命中不查询环境。白名单和环境各自最多4096项、2MiB名称与值字节；重复名称拒绝。环境名称须为 UTF-8，非法编码的值只在实际查询时拒绝；进程捕获时非法名称在计入预算后忽略。

`RestrictFallback()`替换该类名单；向下游交付权限且必须保留原限制时，使用`NarrowFallback(names...)`。后者只允许原回退白名单的子集，超出原名单的名称即使没有对应值也返回Denied；原快照未设回退名单时，允许任意有界的显式集合。它不读取或验证环境值，保留原结构覆盖名单，空集合禁止全部回退查询。两种方法都不会改变原快照或重新读取进程环境。

`DisableEnvironment` 禁止环境回退，`DisablePlaceholders` 跳过所有表达式解析，`PreserveUnresolved` 只保留语法合法但没有值和默认值的引用。显式类型提示仍适用。它们在创建求值器时固定，不由业务配置自行提高权限。

## 环境覆盖

`NewOverlay()` 使用固定环境快照在完整树之上进行字段赋值。默认名称规则是 `APP__` 前缀和 `__` 层级分隔符，例如 `APP__LOG__LEVEL=info` 写入 `log.level`。只折叠 ASCII 大小写，不做 Unicode 归一化；原始名称保留在覆盖来源记录中。多个环境名称映射到同一路径，或同层同时声明父路径和子路径，整轮拒绝，不以环境遍历顺序决定优先级。

```go
overlay, err := naml.NewOverlay(environment, naml.OverlayOptions{})
if err != nil {
    return err
}
overlaid, err := overlay.Apply(ctx, merged.Tree())
if err != nil {
    return err
}
candidate, err := resolver.ResolveOverlaid(ctx, overlaid)
if err != nil {
    return err
}
```

**使用 `ResolveOverlaid()` 接续求值。** 它保留环境输入的字面量身份：默认覆盖中的空值、空白、`true`、`123`、JSON 文本和 `${...}` 都是原样字符串，覆盖值不会再次执行表达式，引用它的其它字段也不会重新解析这些文本。`Tree()` 只供受控数据访问，普通 map 不携带字面量身份；把该副本传给普通 `Resolve()` 会按普通输入处理其中的表达式。

默认覆盖可以替换现有字段的任何值。创建中间字段时，缺失或 null 父级成为映射；已有标量或数组父级不能被隐式改成映射。默认数字名称也是映射键，例如 `APP__SERVERS__0` 的 `0` 不是数组下标。字段名默认非空且无点号、方括号或控制字符；显式OverlayOptions.AllowLiteralKeys允许每段中的字面点和方括号，只有Separator划分层级。路径仍最多4096字节，层级不超过固定Depth。

需要 JSON 容器或数组元素赋值时，宿主显式使用 `OverlayOptions{Structured: true}`。只有去掉前导空白后以 `[` 或 `{` 开头的原值才按严格 JSON 解码：对象和数组保留类型，重复键、非法编码/转义、非有限数、整数溢出及尾随材料拒绝。`true`、`123`、`null` 和 JSON 引号文本仍是原样字符串。JSON 字符串与其全部后代继续受字面量保护，即使包含 `${...}` 也不会再次执行；正常配置字段可按确切子路径引用其中的标量。

Structured 模式在**覆盖前的完整树**中判定每个父级：父级已经是数组时，纯 ASCII 数字段是索引，前导零归一为同一位置；其它父级下仍是原样映射键。索引只能访问已有元素，不追加、扩容或建立稀疏数组。负号、非数字字段、整数溢出和越界都拒绝。同一元素的 `0` 与 `00` 声明构成同层冲突；映射中的 `0` 与 `00` 是不同键。数组中已有 null 元素可以继续创建映射子字段，但不会猜测为新数组。路径计划不采用另一条环境赋值的中间结果，父子赋值仍整轮拒绝。

`OverlayOptions.Mapping` 为 nil 时使用默认规则；非 nil 时复制明确提供的 `OverlayMapping`。空 Prefix 合法；空 Separator 表示在 Prefix 后追加单下划线，并将整个后缀作为一个平面字段，例如 Prefix 为 `CFG` 时，`CFG_A__B` 写入确切键 `a__b`。完整前缀含分隔符最多4096字节，须为无控制字符的 UTF-8。前缀比较折叠 ASCII 大小写；后缀也先折叠 ASCII，再按原样 Separator 分段，自定义字母分隔符应使用小写。

`Environment.RestrictOverlay()` 与 `RestrictFallback()` 互相独立，任意调用顺序都保留另一类名单。覆盖名单按原始确切环境名称选择现存条目，空名单跳过全部覆盖；被排除或不匹配前缀的非法编码值不会被访问。允许且匹配的非法值编码拒绝整轮。占位符名单仍在查询未授权名称时返回 Denied，不把覆盖权限当作回退权限。

`Apply()` 先复制并校验输入树，再完整准备无歧义的覆盖计划，最后写入私有候选。Nodes 累计输入节点、每个覆盖路径段及结构化值的子节点，已预约的值根只计一次；TextBytes 累计输入文本、原始路径段名称、普通环境原值或 JSON 解码后的键/标量与原始数字文本；PathBytes 累计输入路径、每项覆盖的全部路径前缀及 JSON 子节点的真实目标路径。结构化值的深度从实际落点继续计算，不从零重新开始。

StringBytes 限制普通覆盖值及 JSON 的单个键/标量，不限制整份 JSON 容器的原文字节；原文仍受环境快照4096项/2MiB总量限制。结构化解析在剩余 Nodes/TextBytes/PathBytes 内逐节点构造，不因覆盖退还旧输入成本；解析器的单 token 临时材料受环境原文字节限制，不代表进程 RSS 上限。`OverlayReport` 区分 InputNodes、WorkNodes、TextBytes、PathBytes 和 Entries，随后求值使用 Resolver 自身预算。

`Origins()` 返回实际覆盖路径到原始环境名称的独立映射；它与文档来源历史、占位符访问关系分别解释不同阶段。树和来源记录不能通过返回容器被修改。取消、冲突或预算失败不交付部分结果，不改变旧候选；事件只含固定类别与规模，真实调用包括终态日志责任。环境覆盖不会打开来源、构造资源或发布运行态。

## 选择性求值

引导阶段只需要部分字段时，使用 `ResolveSelected()`；已有环境覆盖候选时使用 `ResolveSelectedOverlaid()` 保留字面量身份：

```go
selected, err := resolver.ResolveSelectedOverlaid(ctx, overlaid, []string{
    "application.name",
    "log.level",
})
if err != nil {
    return err
}
values := selected.Values()
```

`Values()` 是规范化路径到结果值的映射，只包含明确请求的字段。请求映射或数组时会求值它的完整子树；请求标量时只访问其实际依赖。未请求且未被依赖的表达式不会检查语法或执行，因此可以暂时包含未就绪引用、循环或未闭合表达式。完整输入仍先复制并校验类型、编码、节点、深度、文本和路径预算，不能用选择性求值绕过结构限制。

空请求列表返回空结果，但仍校验完整输入；空路径显式请求整个根。非空路径采用同一确切字段/数组语法，数组前导零规范化，路径本身不做空白裁剪。缺失配置节点返回 Unresolved，不按同名环境变量补值；只有已有节点的表达式才可触发环境回退。任一请求失败不交付先前成功的部分结果。

每次最多 `MaxSelectionPaths`（4096）个声明和 `MaxSelectionPathBytes`（2MiB）原始路径字节。重复或规范化后相同的路径仍按声明顺序求值、消耗 Visits 和相应展开预算，最终映射保留一个键。输入和求值沿用 Resolver 的固定 Limits，不是为每个请求重新分配一份预算。

`Selection.Report()` 的 Nodes/TextBytes/PathBytes 描述完整输入，HintNodes/HintTextBytes/HintPathBytes 描述 JSON 提示的额外成本，其余字段只计实际求值。`Dependencies()`、`EnvironmentAccesses()` 包含请求及其传递依赖实际发生的访问，不包含未采用分支；它们的名称可能敏感。结果与依赖返回独立容器，默认格式化及 slog 仅显示规模。

选择结果不代表整份配置已完成求值、绑定或业务校验，不能直接当作应用的完整发布候选。选择性完成/拒绝/恢复事件与全树求值分别记录；部分字段成功不会清除全树失败观察。取消、异常退出及同步日志阻塞仍由当前调用承担实际责任。

## 字段类型提示

宿主通过 `Options.Hints` 明确声明类型和表达式策略，不按字段名猜测密码、端口或其它业务类型：

```go
resolver, err := naml.NewResolver(environment, naml.Options{
    Hints: map[string]naml.ValueHint{
        "server.port": naml.ScalarHint,
        "password":    naml.StringHint,
        "template":    naml.LiteralHint,
        "options":     naml.JSONHint,
    },
})
```

| 提示 | 行为 |
| --- | --- |
| StringHint | 求值后必须是字符串；布尔、数字、null 和容器返回 Binding，不隐式格式化 |
| ScalarHint | 字符串仅在是完整合法的 JSON 布尔或原生范围内数字时转换；其它文本原样保留 |
| JSONHint | 将求值后的字符串解析为一个严格 JSON 值，非法内容直接拒绝；原生非字符串不变 |
| LiteralHint | 跳过对应子树的表达式语法检查和执行，原生类型不变 |
| ResolveHint | 覆盖父提示，使用通常求值；不额外转换类型 |

路径采用相同字段/数组语法，空路径表示根，最长结构化父路径优先。一个提示同时作用于匹配的原节点及其后代，因此给整个映射设置 StringHint 也会拒绝映射本身。更具体的提示完全替代父提示。ResolveHint 不能覆盖全局 DisablePlaceholders，也不能撤销 `ResolveOverlaid` / `ResolveSelectedOverlaid` 的环境字面量保护；显式 ScalarHint 或 JSONHint 可以转换受保护环境文本的类型，但不会执行其中的表达式。

ScalarHint 仅接受 JSON 的空白和数字语法。`"001234"`、`"TRUE"`、`"null"`、JSON 引号文本、容器文本及超出 int64/uint64 或有限 float64 范围的数字文本仍是原字符串，不因转换丢失精度或产生非有限数值。`"-0"` 保留浮点负零。原生数字并不会因 StringHint 变成字符串。

JSONHint 允许 null、布尔、数字、字符串、数组或映射；沿用严格 JSON 的唯一键、UTF-8、surrogate、字段名及数值范围要求。只允许一个完整值，不接受 BOM 或通过逗号追加字段。生成的值不会再次执行表达式，也不会递归应用提示；生成子字段不加入原输入的路径索引。后续请求或引用仍只寻址原输入节点。原始文本经提示变成容器或 null 后也不能被占位符引用为标量。

提示映射在 NewResolver 时复制并规范化；最多 MaxHintPaths（4096）项、MaxHintPathBytes（2MiB）原始路径字节。非法提示、路径和编码拒绝，`a[0]` 与 `a[00]` 等重复身份拒绝。声明不要求字段已经存在；选择性求值只应用实际访问节点的提示，未请求字段的提示不会触发类型校验。

JSONHint 每次解析都从实际目标深度和路径开始，先扣除本轮已使用的 Nodes/TextBytes/PathBytes。原输入和全部新解析值累计计费，转换不会退还原字符串成本，也不会为每个字段重置额度。Report 保留输入计数，额外成本分别在 HintNodes、HintTextBytes、HintPathBytes 中提供；二者之和受对应 Limits 约束。生成容器不缓存，重复请求重新解析并计费；已缓存标量不重复解析。原文仍受 StringBytes 与 ExpandedBytes 限制，解析期间检查取消，不交付部分候选。

提示不等于业务类型绑定：ScalarHint 不验证端口范围，StringHint 不验证业务格式。可以继续使用 Binder 转换到目标 Go 类型，宿主仍须在应用配置前完成业务校验。

## 受检类型绑定

`NewBinder()` 固定绑定策略，`Bind(ctx, value, target)` 根据目标 Go 类型转换已经求值的配置。`target` 必须是非 nil 指针；调用期间，输入和目标都不得被其它 goroutine 修改或访问目标的中间状态。

```go
type ServiceConfig struct {
    Port     uint16 `naml:"port"`
    Password string `naml:"password"`
    Enabled  bool   `naml:"enabled"`
    Timeout  *uint64 `naml:"timeout"`
}

binder, err := naml.NewBinder(naml.BindOptions{})
if err != nil {
    return err
}
var configuration ServiceConfig
report, err := binder.Bind(ctx, candidate.Tree(), &configuration)
if err != nil {
    return err
}
```

绑定先复制并验证完整输入，再构造独立目标。全部字段通过且最终取消检查成功后，一次替换目标变量。失败、取消或异常退出保留原目标及其已有容器；成功是从零值构造的完整替换，不沿用旧目标的缺失字段。返回包含终态日志责任，日志阻塞可能延长调用；同一 Binder 可并发绑定不同且独占的目标。不承诺目标对并发读者的原子可见性，宿主须自行同步发布。

| 目标 | 接受规则 |
| --- | --- |
| string 及同底层类型的命名类型 | 只接受字符串，`"001234"` 保持原文 |
| bool | 原生布尔或精确小写 `"true"` / `"false"`，不裁剪空白 |
| int/int8/int16/int32/int64 | 原生整数或受检十进制文本；目标范围外拒绝，浮点不转整数 |
| uint/uint8/uint16/uint32/uint64 | 原生非负整数或十进制文本；允许单个加号，不接受负号、基数前缀或分隔符 |
| float32/float64 | 原生数字或十进制浮点文本；转换后必须有限，保留负零；按目标精度舍入 |
| 指针 | null 变为 nil，其余值新建目标并递归绑定 |
| 切片、固定数组 | 只接受数组；固定数组长度必须完全一致，`[]byte` 不解码 Base64 字符串 |
| 字符串键映射 | 只接受映射，键精确保留，值递归绑定 |
| 无方法接口，如 any | 保持冻结输入的动态类型和字符串，递归复制容器 |
| 结构体 | 按下述明确字段规则绑定映射 |

int/uint 范围随目标平台位宽确定。float32/float64 的整数或浮点转换可能舍入，类型绑定不提供任意精度数值。null 仅能绑定指针或无方法接口；不能把它静默变成数字零、空字符串、空切片或空映射。命名标量按其底层类型执行相同规则。uintptr、复数、函数、channel、非字符串键映射和带方法接口拒绝。

结构体只处理导出字段，默认字段名为 Go 名称且区分大小写。`naml:"name"` 精确重命名，`naml:",optional"` 或 `naml:"name,optional"` 允许缺失后保持零值；指针字段天然可选。其它导出字段必填。`naml:"-"` 和未导出字段不参与绑定，完整替换后为零值。空值与缺失有别：optional 只允许缺失，不放宽已有值的类型。重复目标名、非法路径名称和未知标签选项拒绝。

不隐式展开嵌入字段，不做大小写回退，不读取 json/yaml 标签。映射中的未知字段默认返回 Binding；宿主显式设置 `AllowUnknownFields: true` 才可忽略，但完整输入仍先通过结构与容量门禁。字段名最多4096字节，须符合输入键规则；显式BindOptions.AllowLiteralKeys允许naml标签精确匹配含点或方括号的原键，不表示嵌套绑定。单个导出字段的完整结构标签最多MaxBindingTagBytes（16KiB），包含其它标签。

绑定不执行 `UnmarshalJSON`、`UnmarshalText` 或其它目标方法，也不解析时间、时长、枚举或业务格式。它不重复求值 `${...}`，不打开文件、不构造运行态资源。需要自定义语义时，宿主在绑定成功后显式校验并构造资源；不能把绑定成功当作业务校验或应用发布完成。

BindOptions.Limits 限制本次完整输入的复制，零值使用 DefaultLimits。目标构造另受 Values（默认100000次访问）、Fields（默认100000次字段描述访问）及 StorageBytes（默认32MiB）限制；这些字段为0使用默认，负数拒绝。目标深度使用 Limits.Depth，指针和动态接口包装也占深度及访问次数，深层动态树可能比直接类型化树更早达到限额。

StorageBytes 在反射分配前累计根类型、指针目标、切片元素、映射键值和动态接口目标的类型存储大小；嵌入字段和固定数组已包含在父类型大小内。字符串材料已由输入文本预算限制。该计数不包含 map/反射元数据、分配器开销或并发调用总量，不是 RSS 限制。Fields 包含未导出与被忽略字段，重复构造同一结构体也重复计费。成功的 BindReport 提供 InputNodes、Values、StorageBytes、Fields；失败报告为零且不交付候选。

绑定有独立的准备、完成、固定拒绝与恢复事件，不输出字段名、目标类型名或原值。ConfigError.Path 提供受保护的字段定位，错误正文仍只有固定类别。异常 context 的 panic/Goexit 保留原控制流，终态观察不会将其当成正常成功。

## 容量与失败

零值 `Options` 使用下表预算。自定义 `Limits` 必须完整提供正值；Depth 最多256。预算限制候选工作量，不代表进程 RSS 上限，也不限制宿主调用前已分配的输入。

| 限额 | 默认值 | 计费范围 |
| --- | --- | --- |
| Depth | 64 | 树深度、表达式嵌套和依赖求值栈 |
| Nodes | 100000 | 输入树与 JSON 字段提示新增节点的累计数量 |
| StringBytes | 1MiB | 单个字符串、数字输入文本和展开后的文本 |
| TextBytes | 32MiB | 输入及 JSON 字段提示的键、字符串、原始数字文本和其它标量文本 |
| PathBytes | 32MiB | 输入及 JSON 字段提示的规范化节点路径累计字节 |
| ExpandedBytes | 16MiB | 实际展开文本，缓存再次命中也计费 |
| Visits | 200000 | 全部节点与引用访问，缓存命中也计费 |
| Tokens | 100000 | 全树语法节点，包含未采用的默认分支 |

容器分配和候选结果文本复制前检查相应预算，语法中间态受输入及语法节点预算限制；循环输入容器由有限深度拒绝。上下文在复制、解析和依赖边界检查，取消不会返回部分候选，也没有用于强行中断同步工作的后台 goroutine。

`ConfigError.Kind()` 是固定类别；默认错误格式不含字段名或正文。`Path()`、`Tree()`、`Dependencies()` 和 `EnvironmentAccesses()` 是显式数据访问入口，返回的业务名称或值可能敏感，由宿主保护。快照和候选的普通格式化及 slog 属性只显示规模。

组件通过 `nalog.For("naml")` 输出准备、完成和有效观察 INFO，容量或期限 WARN，其它解析拒绝 ERROR，取消 INFO。故障使用固定来源门禁，不按字段名扩张状态，不输出原始配置、环境值或底层错误正文。候选返回包含本次日志输出责任；同步输出阻塞可能延长调用，独立求值不持共享配置锁。成功解析不意味着配置已绑定、业务校验通过或资源已经生效。

## 范围

本组件处理内存树、环境回退与结构覆盖、字段类型提示、受检 Go 类型绑定、完整或选择性求值、受控文件与目录读取、冻结文件批次与 profile、名称快照匹配与自然排序、严格 imports 声明及来源装配、分阶段配置引导、有界最终值与来源观察指纹、不可变来源观察计划、有界事件关联、重扫信号和受管来源轮询、宿主 Reader 读取、严格 JSON/YAML/TOML 文档解码与有序合并。远端读取、操作系统原生事件监听、密钥和资源热替换由宿主安排。宿主自行选择其它 YAML 库时，仍应先限制来源大小并校验重复键等文档语义，再调用求值器；直接解码成 map 不能恢复已丢失的重复键信息。

表达式的查找、转义和标量合同采用严格模型。Go 的根映射限制、原生数值范围、错误类别及全树语法/路径预算独立定义，不能据组件名称推导其它语言的全部配置运行时已经可用。组件不自行初始化或关闭全局日志，也不持有运行时连接和应用发布权。
