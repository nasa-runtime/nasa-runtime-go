# naws-proto

长连接的消息与控制结构编解码、业务结构体的静态协议生成，以及有界的动态 schema 编译和 FAST_FIXED primitive 布局。导入 `nasa/naws-proto`，Go package 标识符为 `naws_proto`。网络连接与鉴权由宿主负责。

## 模式与结构

| Mode | 线上的 ordinal | 当前支持 |
| --- | --- | --- |
| `JsonBytes` | 0 | JSON 表示 |
| `VarintTlv` | 1 | 标签与变长编码 |
| `BitpackTlv` | 2 | presence bitmap 与按 tag 排列的字段 |
| `FastFixed` | 3 | 静态生成、动态计划和独立 FixedPlan 的定宽标量布局 |

内置 `Message`、`AuthRequest`、`AuthResponse`、`CloseReason`、`ClusterEvent`。每种结构通过 `Encode(mode)` 与 `Decode(mode, data)` 使用共同模式；字段 tag、整数宽度、空值和模式 ordinal 是线协议，不能根据字段声明次序随意变更。

## 定宽primitive计划

NewFixedPlan(schema, limits)接收宿主明确构造的FixedSchemaDescriptor并固定唯一FAST_FIXED布局。
只允许bool、i8、i16、i32、i64、char、f32和f64，所有字段必须Nullable为false；字符串、字节、枚举、引用、集合及未知类型拒绝。
内置五种消息结构含有可空或变量字段，因此它们的FastFixed入口继续返回ErrUnsupported，不因存在独立计划而自动启用。

```go
plan, err := naws_proto.NewFixedPlan(naws_proto.FixedSchemaDescriptor{
    SchemaID: "sensor",
    Fields: []naws_proto.FixedFieldDescriptor{
        naws_proto.DefaultFixedField(20, "sequence", naws_proto.FixedI64),
        naws_proto.DefaultFixedField(10, "active", naws_proto.FixedBool),
    },
}, naws_proto.DefaultFixedLimits())
if err != nil {
    return err
}
body, err := plan.Encode(map[string]naws_proto.FixedValue{
    "sequence": naws_proto.NewFixedSigned(42),
    "active": naws_proto.NewFixedBool(true),
})
```

字段按tag升序排列，与声明顺序无关；正tag必须唯一且不超过int32上限，字段名必须唯一。
SchemaID及字段名须为非空、最多128个UTF8字节且无Unicode控制字符的原文，不自动trim或改变大小写。
一个对象最多256字段，空对象允许零长度业务区。Schema及返回的Descriptor都使用独立切片，公开句柄或原描述重赋不能改变已编译布局。

| primitive | 字节 | 编码 |
| --- | --- | --- |
| bool | 1 | 只允许0和1 |
| i8、i16、i32、i64 | 1、2、4、8 | 小端二进制补码，不使用zigzag |
| char | 2 | 小端单个UTF16码元，二进制可保留surrogate，不等同于Unicode字符串 |
| f32、f64 | 4、8 | 小端IEEE754原始位，保留NaN负载、Infinity和负零 |

业务区没有bitmap、tag、长度前缀或可空标记；双方必须先固定同一schema和模式。
DefaultFixedLimits提供MaxFields=4096、MaxMessageBytes=1MiB和MaxValues=65536；全部预算须为正，
各硬上限为65536、64MiB和1000000，单对象仍受256字段限制。DefaultFixedField提供64KiB MaxBytes和1024 MaxElements；
完整字段预算元数据也必须为正且落在对应消息/值上限内，即使primitive实际不使用变量内容。
整个固定布局超过MaxMessageBytes时在编译阶段拒绝，不交付永远无法满足消息额度的计划。

Encode接收精确字段名与FixedValue；nil与空对象等价，缺失primitive使用自己的零或false，显式零值FixedValue是null并被拒绝。
NewFixedSigned保留完整i64，编码为较窄字段前验证范围，不隐式截断；布尔、char和浮点均使用各自明确构造器。
NewFixedF32Bits与NewFixedF64Bits直接接收原始位，不经JSON或较宽浮点转换。各读取方法只接受同一原种类。
输入值预算计入对象及全部字段，省略后的缺省字段也计费；显式输入对象的全部名字字节还计入MaxMessageBytes，未知或无界名字先拒绝再查找。
所有值和预算通过后才分配最终输出，不交付部分帧。

Decode要求准确固定长度并验证整个对象，非法布尔、截断、尾随字节或预算不足均不交付部分结果。
返回值不借用输入切片；输入在调用期间不得并发修改，返回后可安全复用。不同请求可并发复用同一不可变计划。
Size只交付布局长度，不证明任意同长度字节已通过校验。ErrFixedSchema、ErrFixedValue、ErrFixedLength和ErrLengthExceeds保持固定失败分类，不包含原schema或业务值。
计划和值的默认fmt、JSON及slog不展开原描述或标量；显式读取通过Descriptor和类型化getter完成。
该计划读写定宽 primitive 业务区，网络帧、模式协商和认证由宿主负责。

## 动态目录编译

`CompileSchemaPlan` 从宿主提供的封闭 `SchemaDescriptor` 目录选定一个根对象和一种模式。对象字段及对象列表只能引用同一目录的定义。编译检查引用环、重复名称与 tag、枚举成员、字段额度、引用深度和累计展开字段数。复用同一个对象定义的多条引用各自计入展开额度。

`Descriptor` 交付按 tag 排序的根定义副本，包括独立的枚举与集合元素定义。`FixedSize` 为符合 FAST_FIXED 合同的计划给出精确布局字节数。目录最多 1024 项，单对象最多 256 个字段，BITPACK_TLV 单对象最多 64 个字段。深度、总字段数、消息字节和动态值数量由 `SchemaLimits` 指定。

`ParseSchemaDescriptorJSON` 读取单个 `schemaId` 对象，`ParseSchemaCatalogJSON` 读取以定义名称为键的描述目录。字段缺省为非空、64 KiB 和 1024 元素。显式数字和布尔值按原类型验证，重复键和未知属性会拒绝。描述文档使用独立的 64 MiB、10 层深度和百万节点上限；编译时仍使用调用方传入的 `SchemaLimits` 验证引用、布局和字段额度。

`ImportJSON` 和 `ExportJSON` 按编译的同一 schema 转换 JSON，保留计划原来的线协议模式。动态对象使用 `SchemaObject`，定宽标量沿 `FixedValue`，文本、字节、列表和枚举分别使用其明确类型。整数保留完整精度，浮点支持 Java 的 NaN、Infinity 文本和负零，char 绑定单个 UTF-16 码元。直接字节字段用有符号数字数组，列表中的字节成员用 Base64。导入会校验整个文档的重复键、字符、深度和节点数，再跳过未声明字段；输出要求已声明字段，并按 Java JSON 约定省略可空的空引用。字段额度、调用方对象和最终编码使用各自明确的容量检查。

`Encode` 和 `Decode` 依据动态计划的模式处理 JSON_BYTES、VARINT_TLV、BITPACK_TLV 和 FAST_FIXED。VARINT_TLV 按 tag 发送，接收允许顺序改变并拒绝重复的已知 tag。已知标量的线类型须匹配；兼容读取可跳过未知的变长整数与长度分隔字段。BITPACK_TLV 以 1、2、4 或 8 字节的小端位图表示按 tag 排序的字段，目录外的保留位必须为零。FAST_FIXED 按 tag 排列非空定宽标量并精确核对整条正文长度，保留浮点原始位和单独的 UTF-16 码元。嵌入对象继续使用父级的原模式，列表由元素数和逐成员长度组成，零长度成员按空值解释。解码的字节数据由返回对象独立持有。

## 生成业务结构体协议

在包含具名 Go 结构体的文件中声明生成命令和每个字段的 `proto` tag，再在该包运行 `go generate`。

```go
package telemetry

//go:generate go run nasa/naws-proto/cmd/naws-proto-gen -type Reading -out reading_protocol.go

type Reading struct {
    Sequence int64   `proto:"20" json:"sequence"`
    Active   bool    `proto:"10" json:"active"`
    Voltage  float32 `proto:"30" json:"voltage"`
}
```

生成文件与业务源码位于同一包并继承显式构建条件。使用 GOOS 或 GOARCH 文件名后缀时，输出使用相同后缀。手动执行命令时用 `-source` 指定输入文件，`-runtime` 可指定协议运行时的导入路径。已有的生成文件可重新生成，目标中包含其它内容时拒绝覆盖。[生成命令](cmd/naws-proto-gen/README.md)

`*Reading` 使用 `Encode(mode)` 和 `Decode(mode, body)`。VARINT_TLV 和 BITPACK_TLV 按 tag 升序处理，已知重复 VARINT_TLV tag 以最后一次出现为准。FAST_FIXED 只接受全部由定宽标量组成的结构。JSON_BYTES 采用 Go `encoding/json` 和该类型的字段标记或自定义 JSON 方法。跨语言使用 JSON 时，双方须约定同样的字段名、字节数组表示和缺省值。失败时 `Decode` 保留接收者原业务值。

`BindProtocolField` 为确定类型的 Go 字段提供二进制绑定，`EncodeProtocolFields` 和 `DecodeProtocolFields` 以 tag 升序消费最多 64 项绑定。支持 `bool`、`int8` 至 `int64`、`uint16`、`float32`、`float64`、`*string`、`[]byte` 和 `[]*string`。tag 范围为 1 至 2^61−1。固定布局只用定宽标量。解码应绑定独立候选，全部成功后再替换目标对象。

## 空值与所有权

可选字符串使用 `*string`；可选字节和数组区分 nil 与非 nil 空切片。字符串数组还可含 nil 元素。整数和布尔字段按结构合同编码，零不自动等于缺失。JSON 的字段与数组语义见 [schema.go](schema.go) 和 [json.go](json.go)。

解码返回错误时不要发布部分业务对象。宿主限制输入长度和嵌套数据规模，网络 frame 边界由 naws 处理；编解码成功不证明消息来自受信任节点。需要保留或并发修改输入输出时，按具体入口确认副本与别名，不能假设所有路径都深拷贝。

## 配置与能力边界

无 YAML 或全局初始化。模式必须由双方显式协商，调用方须为每种业务结构固定字段合同。

[长连接](../naws/README.md) · [接收容量](../naws/docs/receive-budget.md)
