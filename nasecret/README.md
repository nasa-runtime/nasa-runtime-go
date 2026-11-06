# nasecret

`nasecret` 把宿主已取得授权的内存、Reader、固定根文件或显式绑定provider分片按声明顺序拼接，执行一次严格解码，并把结果保存在不暴露内部可写切片的容器中。Reader、文件与provider可交错排列，共享整批编码输入和读取次数预算，在全部文件真实关闭、adapter真实返回后才交付材料。也可将多个材料复制为独立的同代快照，用私有摘要识别新增、移除和正文变化。输入、读取次数、单项材料、快照总量与目录数量都有硬上限；失败不交付部分结果。读取返回独立副本，主动销毁清除对象自己的存储并关闭后续复制资格。

宿主预先授权内存、Reader、`os.Root`根能力或独立初始化的provider。`NewVaultKV2Provider`可显式创建Vault/OpenBao KV v2客户端，限定目标、TLS信任、响应大小、总期限和真实在途数。`NewSnapshotOwner`持有独立同代副本，用读取作用域保护已受理请求，退役时等待真实退出再清除材料。`NewSecretRotator`可对宿主明确实现的消费者执行全部准备、顺序提交与失败逆序放弃。组件不读取进程环境、不隐式构建网络客户端、不解析普通配置中的秘密引用；来源权限、provider独立启动信任、配置脱敏、消费者适配与退役接线仍由宿主安排。材料ID只作业务关联，不授予文件路径或远端访问权限。

## 使用

导入路径为 `nasa/nasecret`。以下片段在宿主函数中运行，`ctx` 和 `fragments` 由宿主提供；宿主在整个调用返回前保持分片内容及切片列表稳定。

```go
material, err := nasecret.DecodeFragments(ctx, nasecret.DecodeOptions{
    ID:       "service/signing-key",
    Encoding: nasecret.Base64AfterConcat,
    MaxBytes: 64 << 10,
}, fragments)
if err != nil {
    return err
}
defer material.Destroy()

body, err := material.Copy(ctx)
if err != nil {
    return err
}
defer clear(body)
// 将body交给显式受信的业务使用者；其额外副本仍由该使用者负责。
```

分片只是传输或存放材料的拆分方式，不是门限秘密共享方案。分片的拼接顺序、数量与编码必须由受信合同确定。不要把正文、返回副本或其字符串转换写入普通配置、错误或日志。

## 编码与容量

| 项目 | 规则 |
| --- | --- |
| ID | 1至128个ASCII字节；以`/`分段，每段只含字母、数字、`-`、`_`、`.`；空段和单独`.`或`..`拒绝 |
| 分片 | 至少1份、最多32份；允许空分片，但完整解码结果必须非空 |
| MaxBytes | 必须显式设置为1至16MiB，零值无效；约束最终材料 |
| Raw | 原样拼接，允许任意二进制；输入总上限为MaxBytes |
| Base64AfterConcat | 带标准padding的严格Base64；输入总上限为`4 * ceil(MaxBytes / 3)` |
| HexAfterConcat | 大小写十六进制；输入总上限为`2 * MaxBytes` |

所有分片先拼接，再只解码一次。不会trim、补换行或分别解码每份分片。Base64拒绝CR/LF、空白、URL字母表、缺失或额外padding以及非零尾部填充位；多个已经独立padding的片段拼在一起不会自动成为合法材料。Hex拒绝空白、前缀和奇数位。

输入总长在分配和复制正文之前完整预检。Base64的输入预算按编码组舍入，因此合法编码仍可能解出超过MaxBytes的结果，这时返回TooLarge。单调用最多持有有限的拼接及解码缓冲；复制和解码可能同时保留不同缓冲，预算不代表进程RSS或全部并发调用的总内存上限。Raw直接把私有拼接存储交给结果容器。

`ctx` 在预检、每4096字节复制块以及解码前后检查；Copy在复制前后检查。标准解码和一次有界内存复制不会被context抢占，组件不创建后台任务。最终检查通过后取消，不会撤回已经完成的材料；随后同步日志仍可能等待，直到日志返回才交付结果。

## 有界Reader分片

`DecodeReaders(ctx, options, sources, readerOptions)`接受宿主独占借出的`[]io.Reader`，依声明顺序将每份来源读到明确EOF，再调用同一严格解码合同。它不取得来源的关闭权，不隐式重试、重新打开或回退已经消费的字节。

```go
material, err := nasecret.DecodeReaders(ctx, nasecret.DecodeOptions{
    ID:       "service/signing-key",
    Encoding: nasecret.Base64AfterConcat,
    MaxBytes: 64 << 10,
}, sources, nasecret.ReaderOptions{
    ReadCalls: 4096,
})
if err != nil {
    return err
}
defer material.Destroy()
```

来源数量和最终材料额度与内存入口一致，编码输入上限对所有分片累计计算。整批在任何实际Read前检查规格、来源数量以及nil或typed nil；宿主在整个调用期间保持列表稳定，并确保没有其它读取者并发消费这些来源。调用方负责来源的身份、权限、完整性证据、期限和最终关闭；本入口不提供路径限制、来源复验或远端协议认证。

ReaderOptions.ReadCalls为0时默认65536，显式范围为1至1048576。计数涵盖整批所有实际Read，包括零进展、最终EOF探测及异常退出的调用。次数耗尽但尚未证明全部EOF时返回ReadLimit；不会因已达到期望字节数而直接当作完整材料。

每次读取缓冲最多32KiB，并按剩余输入额度收紧；恰好达到容量时还需最多消费一字节判断是否超限。超出的字节不进入材料，返回InputTooLarge并停止后续来源。单次返回有效数据及`io.EOF`属于完整分片；其它错误，包括包装或合并的EOF，统一返回脱敏Unreadable。负长度、超过所给缓冲的长度和连续100次`(0, nil)`也返回Unreadable；正字节进展重置连续空读计数。空分片可以读到EOF，但全部材料解码后仍须非空。

取消在每次Read前后检查；如果Read正在阻塞，原调用必须等待它实际返回，不创建遗留读取goroutine，也不擅自Close来源。宿主可为来源设置自身支持的I/O期限或关闭策略，随后仍需等待实际调用结束。panic/Goexit保持原控制流；失败和异常清除组件自己的读取与拼接缓冲，不保证清除Reader内部持有的原始数据。

拼接缓冲扩容的capacity不超过编码输入预算，替换下来的旧缓冲在复制后清除。解码阶段取得独立输入副本，原读取缓冲在整次调用返回时清除；扩容和解码期间可能同时保留多份有界缓冲，该额度不等于RSS上限。

完整读取与有效材料是两个独立阶段：`secret_read_complete`只证明所有分片已经EOF，随后编码仍可能非法。读取完成日志阻塞期间取消，日志返回后会在解码入口拒绝，不交付材料；同步日志本身仍由原调用等待。

## 固定根内的文件分片

宿主通过`os.OpenRoot`取得可信目录能力，再构造`NewFilePlan(root, options, paths, readerOptions)`。构造器复制路径列表及字符串，冻结根、材料规格、读取预算与声明顺序，不访问来源或创建后台任务；原路径列表的后续修改不会改变计划。

```go
plan, err := nasecret.NewFilePlan(root, nasecret.DecodeOptions{
    ID:       "service/signing-key",
    Encoding: nasecret.Base64AfterConcat,
    MaxBytes: 64 << 10,
}, []string{
    "keys/prefix",
    "keys/suffix",
}, nasecret.ReaderOptions{
    ReadCalls: 4096,
})
if err != nil {
    return err
}
material, err := plan.Load(ctx)
if err != nil {
    return err
}
defer material.Destroy()
```

root必须已初始化；所有计划使用者真正结束后才由宿主关闭，宿主不得在使用期间覆盖Root句柄。FilePlan本身不取得Root关闭权，也不保留长期文件句柄。可并发Load，每次独立计费并得到独立材料；计划不保存上一次材料，不提供自动重试或来源监听。

paths必须为1至32项，每项最多4096个UTF-8字节，合计最多64KiB。路径须为规范相对形式，拒绝绝对路径、`.`、`..`、重复分隔符、需要Clean改写的路径、非法UTF-8及控制字符。重复路径合法，按声明位置重复读取和累计计费；不会把分片列表当作文件集合去重。

`os.Root`在实际访问时约束符号链接。根内相对链接允许，绝对链接或越界链接拒绝；根目录改名后仍使用原目录身份。硬链接和挂载点不构成这层根能力的隔离边界，应使用宿主管理的材料目录。当前文件入口支持darwin、linux、freebsd、netbsd、openbsd、dragonfly；其它平台构造返回Unsupported，内存与Reader入口仍可使用。

每次Load按序打开只读、非阻塞句柄，随后根据实际句柄确认普通文件，目录、FIFO及其它特殊文件返回FileType。打开或元数据访问失败返回脱敏FileReadFailed，不区分允许跳过的缺失；文件计划没有optional语义。普通文件内核I/O仍可能阻塞，取消不抢占它。

读取前以文件大小检查剩余累计输入额度，读取中继续使用同一ReadCalls和编码字节总预算并要求EOF。读取后核对实际句柄与固定路径的文件身份、长度、模式、修改时刻及读取长度，已观察变化返回SourceChanged。每个文件在进入下一项之前真实关闭；所有文件关闭成功以后才解码。Read额度不足时不打开下一份文件，已打开文件在取消、失败、panic和Goexit路径中仍承担真实关闭责任。

Close失败不交付材料，返回CloseFailed；同时存在其它原因时通过`errors.Join`保留脱敏首要原因，并单独输出固定关闭失败ERROR。下一次真实Close成功记录恢复。日志I/O和未完成的真实文件操作都属于原Load调用；等待期限不证明调用已经退出。

元数据复核只是已观察事实，不能排除恢复元数据的并发写入，也不能保证复核之后文件不变。多个分片逐项读取不构成文件系统事务；需要一致来源帧时，宿主应使用受控文件发布协议。FilePlan不保存可用于后来复验的来源证据，也不声明材料已获得业务发布资格。

## 混合Reader与文件分片

`DecodeSources(ctx, root, options, sources, readerOptions)`接受有序`[]nasecret.Source`，每项必须恰好设置Reader、File或Provider。整个列表、typed nil、provider绑定、编码预算和全部文件路径在任何Read/Open之前校验并冻结；无文件时root可以为nil，Reader与provider调用不受文件平台限制。存在文件时沿用FilePlan的固定根、规范路径、累计64KiB、普通文件和元数据复核规则，不从Reader、材料ID或配置正文推导文件权限。

```go
material, err := nasecret.DecodeSources(ctx, root, nasecret.DecodeOptions{
    ID:       "service/signing-key",
    Encoding: nasecret.Base64AfterConcat,
    MaxBytes: 64 << 10,
}, []nasecret.Source{
    {Reader: prefix},
    {File: "keys/middle"},
    {Reader: suffix},
}, nasecret.ReaderOptions{
    ReadCalls: 4096,
})
if err != nil {
    return err
}
defer material.Destroy()
```

示例中的prefix、suffix由宿主独占借出，root在整个调用中保持有效。每个文件真实Close完成后才进入下一份Reader或文件；借用Reader即使实现io.Closer也不会被关闭，Root同样仍由宿主关闭。任意来源失败即停止后续消费，不回退、不重新打开或重试已经消费的来源。重复路径按位置重复读取。

全部来源合计最多32项，共用同一ReadCalls和编码输入预算，切换来源不重置计数。一次完整Provider.Read计一次，adapter内部网络或存储操作由其自身约束，不冒充这层ReadCalls已覆盖的工作。输入上限按完整编码计算，例如16MiB最终材料可接受32MiB十六进制输入，文件大小预检和provider调用参数使用前缀消费后的剩余额度。全部Reader EOF、文件复核及Close和provider读取成功后只解码一次，编码字符可跨来源边界，不能把每个文件先按Raw解码再拼接代替这一合同。

失败或异常清除本次读取与拼接缓冲，不交付部分材料。真实Read、Close及终态日志仍属于原调用；最终解码完成后的日志等待期间发生取消，不撤销已经完成的结果。完成事件中的closed_files只计本次成功读取、复核和关闭的文件，不表示其它失败路径遗漏关闭。Source的默认格式化、结构化日志和JSON不会展开Reader内部数据或File路径；显式访问公开字段的宿主仍须保护这些数据。

## 固定provider与缓冲移交

宿主先用`NewProviderRegistry(map[string]Provider)`冻结最多16个adapter，再调用`registry.Bind(name, key)`取得不可变`ProviderFragment`，作为`Source{Provider: fragment}`交给DecodeSources。注册和绑定不调用adapter；空注册表合法，名称必须为1至64个ASCII字母数字或`-_.`，key为1至512字节有效UTF-8且无控制字符。名称和key不做trim、大小写或路径规范化，具体key协议由adapter进一步校验。注册映射被复制，之后修改原map或替换变量不会改变既有绑定；nil和typed nil来源拒绝。

```go
registry, err := nasecret.NewProviderRegistry(map[string]nasecret.Provider{
    "primary": adapter,
})
if err != nil {
    return err
}
fragment, err := registry.Bind("primary", "team/service#field")
if err != nil {
    return err
}
material, err := nasecret.DecodeSources(ctx, nil, nasecret.DecodeOptions{
    ID:       "service/signing-key",
    Encoding: nasecret.Raw,
    MaxBytes: 64 << 10,
}, []nasecret.Source{
    {Provider: fragment},
}, nasecret.ReaderOptions{})
if err != nil {
    return err
}
defer material.Destroy()
```

adapter由宿主提供并实现`Read(ctx, key, maximum) ([]byte, error)`。maximum是整批剩余编码输入字节数，可能为0，最多32MiB；adapter应在分配和读取时执行该额度。成功表示完整分片，空分片可与其它来源拼接。返回的非nil切片无论是否伴随error，都把**完整capacity的独占分配**移交组件；adapter不得再保留、读取、写入或复用它，也不能交付共享缓存或其它对象的子切片。组件在复制前再次检查长度，处理后清除全部capacity，再记录读取终态；超限、错误、取消、panic/Goexit或日志异常均不将部分材料交给调用方。adapter尚未返回的缓冲和内部副本仍由adapter负责。

原始adapter错误统一变为ProviderFailed，不向错误或日志保留响应、token或任意底层正文。调用方context在实际返回后已经取消时，保留对应取消或期限错误。一个声明只调用一次，不隐式重试、回退或生成后台goroutine；调用正在阻塞时，即使context到期，调用者仍须等待adapter真实返回。读取完成日志之后、最终解码之前仍会检查取消。注册表和绑定不关闭adapter，宿主须在全部使用者真实结束后释放其连接、凭据和其它资源。

adapter是宿主受信代码：通用注册表无法约束它未返回的内部分配、自动重试或网络访问，也不提供缺省超时。宿主必须给出适当context预算，并由具体adapter落实目标授权、响应上限、重定向、响应关闭、凭据保护与并发合同。bootstrap凭据与信任根须来自独立来源，不能反向依赖同一provider的输出。注册表不自动创建Vault/OpenBao/KMS客户端，不解析应用的provider声明或授予所有key访问权；公开的Bind能力只能交给已授权的宿主代码。注册表、绑定和Source的默认格式化、JSON、slog均不展开名称、key或adapter。

## Vault/OpenBao KV v2

`NewVaultKV2Provider(ctx, endpoint, mount, token, options)`在构造时冻结目标、信任池和独立token副本，不建立网络连接。token由宿主从独立信任根取得，必须为1至8192字节的可见ASCII；构造成功后原SecretBytes仍归宿主，可以销毁，不影响adapter。不得用同一provider取得它自身的启动token。

```go
adapter, err := nasecret.NewVaultKV2Provider(ctx,
    "https://vault.example.com", "secret", bootstrapToken,
    nasecret.VaultOptions{
        Timeout:          3 * time.Second,
        MaxResponseBytes: 256 << 10,
        MaxInFlight:      16,
        AllowedHosts:     []string{"vault.example.com"},
    },
)
if err != nil {
    return err
}
registry, err := nasecret.NewProviderRegistry(map[string]nasecret.Provider{
    "vault": adapter,
})
if err != nil {
    _ = adapter.Close(context.Background())
    return err
}
fragment, err := registry.Bind("vault", "team/service#signing_key")
```

片段中的`bootstrapToken`由宿主提供；`fragment`可用于DecodeSources，也可通过应用的显式ProviderKeys授权使用同一个registry。宿主在全部使用者结束后调用`adapter.Close(ctx)`，并检查返回值；注册表不代为关闭。

endpoint最多4096字节，只接受HTTP(S)、规范ASCII路径前缀；拒绝userinfo、query、fragment、百分号编码、反斜杠、空路径段和点段。HTTPS验证服务身份，默认系统CA，非nil RootCAs在构造期复制，最低TLS 1.2；没有跳过验证选项。HTTP只允许精确localhost、127.0.0.1或::1；明文localhost直接连接回环地址，不依赖DNS或hosts。AllowedHosts为空时只授权固定endpoint，非空时按host忽略大小写精确匹配，最多256项、每项253字节；它不提供跨目标跳转权限。HTTPS名称仍由正常DNS解析，host名单不是IP网络名单。

mount为一个1至128字节ASCII字母数字`-_.`段，不能是`.`或`..`。Read的key为`path#field`，整体最多512字节；path最多32个同样规则的段，field为一个同样规则的段。请求为`GET <endpoint前缀>/v1/<mount>/data/<path>`，token放在X-Vault-Token头。每次读取使用独立HTTP/1.1连接，不复用连接、不读取代理环境、不跟随重定向、不自动重试、不自动解压；localhost的IPv4/IPv6连接回退不重新发送HTTP请求。

| VaultOptions | 零值默认 | 显式范围 |
| --- | --- | --- |
| Timeout | 3秒 | 正数至365天，宿主context更早到期时优先 |
| MaxResponseBytes | 256KiB | 1字节至8MiB，所有响应字段均计费 |
| MaxInFlight | 16 | 1至256，直到实际读取、关闭、解析及终态日志结束才归还名额 |

只接受2xx、无Content-Encoding或identity响应。Content-Length超限在读取前拒绝，流式正文最多多读一字节判定超限。JSON必须是有效UTF-8，代理项必须完整配对；精确小写`data.data`对象下的**全部值必须是字符串**，指定字段必须存在且非空。信封的其它字段被忽略，但仍占响应与最多128层的结构预算；外层、data信封和字符串映射合计最多4096个直接字段，同一对象直接键重复即拒绝。该重复键规则比采用末值覆盖的解析器更严格，不把含重复键的响应视为可移植材料。

Read的maximum仍是完整分片的剩余编码字节额度。字段超额不会截断；maximum为0时在发流前拒绝，因为该adapter没有合法空字段。响应Body必须真实Close后才解析，任何读取、结构、容量或关闭失败均不交付正文。显式拥有的读取暂存、扩容旧缓冲、原文及未交付结果尽力清除；HTTP头字符串、标准JSON解码器内部副本和运行时复制不提供强擦除保证。响应容量与在途额度限制各自工作，不代表整个进程的内存硬上限。

Close先关闭新读取准入，再等待已受理调用；等待取消不会中断已受理调用的原context，也不丢失清理责任。最后一个读取者真实结束后清除token副本、关闭空闲连接并完成最终日志，无需额外后台清理协程或再次Close。Snapshot中的Closed表示物理清理完成，Close成功还要求最终关闭日志已结束；重复Close可继续等待。同一实例的并发关闭日志以state_sequence表示逻辑顺序，物理输出顺序可能不同。网络和解析预算不能抢占同步Close或日志，调用返回前仍承担这些责任。

直接使用adapter时，通过`errors.Is`区分ErrVaultConfiguration、ErrVaultUnavailable、ErrVaultResponse、ErrVaultLimit、ErrVaultClosed、ErrVaultClose及context取消/期限；关闭错误可与首要失败并存。经通用Provider入口使用时，外部adapter失败仍统一为ProviderFailed。构造、读取、关闭等待使用固定有界日志门禁，包含抑制数和恢复事件；目标、路径、字段、token、正文和原始错误不进入默认格式化、日志或错误文本。adapter不实现token续约、登录认证、KMS或自动provider装配，也不自动加入消费者轮换。

## 所有权与销毁

DecodeFragments不修改宿主原始分片。成功返回后，宿主可以修改或清除原始输入；Copy返回的切片也可独立修改，均不会改变容器中的正文。复制SecretBytes句柄会共享同一份私有存储，任一句柄调用Destroy都使其它句柄失去后续复制资格。

Copy与Destroy在私有存储锁下线性化。已经完成内部复制的调用拥有独立缓冲，即使它还在等待自己的恢复日志，Destroy也不会清除该缓冲；该调用仍可能成功返回。Copy返回后，宿主负责其使用期限与清除，不得假定原容器Destroy会追踪或撤销副本。

Destroy先覆盖容器自己的完整缓冲并撤销复制资格，再在锁外记录INFO。`Snapshot().Destroyed`表示原存储已经清除，不表示全部副本、其它调用或其日志都已结束。幂等重复Destroy可以在首次调用仍等待日志时返回。nil和零值容器视为已销毁，Copy返回Destroyed。

失败、取消或异常退出时，组件尽力覆盖本调用尚未交付的自有缓冲，保持panic/Goexit原控制流。没有finalizer、锁页内存或特殊分配器，也不承诺消除编译器、运行时、转储或外部使用者保存的副本。需要更强内存保护的宿主须独立选择符合其威胁模型的存储和运行环境。

## 同代材料快照

`NewSnapshot`先完整校验身份声明，再逐项复制材料；某项失败就清除本次已复制的正文。输入容器的所有权保持不变，宿主在构造成功后销毁原容器，不会影响新快照。空集合合法，可表示这一代没有任何材料。

```go
snapshot, err := nasecret.NewSnapshot(ctx, generation, []nasecret.SnapshotEntry{
    {
        ID:       "service/signing-key",
        Material: material,
    },
}, nasecret.SnapshotOptions{
    Entries: 8,
    Bytes:   1 << 20,
})
if err != nil {
    return err
}
defer snapshot.Destroy()

body, found, err := snapshot.Copy(ctx, "service/signing-key")
if err != nil {
    return err
}
if found {
    defer clear(body)
}
```

`generation`由宿主提供，必须为正uint64；构造器接受相同或更小的正代号，不自动递增、不关联配置版本，也不授予安装资格。宿主必须从一致的来源帧准备整个声明列表。逐项复制保证成功结果自身固定，不把多个外部来源或输入容器变成一次原子读取事务。

| SnapshotOptions | 默认值 | 允许范围与计费 |
| --- | --- | --- |
| Entries | 1024 | 1至1024；完整声明数量在创建材料目录之前检查，重复ID拒绝 |
| Bytes | 16MiB | 1至64MiB；每个ID分别累计正文长度，同一输入容器关联两个ID也计两份 |

每项材料仍不超过16MiB。复制前在原容器的读锁内检查它尚未销毁且长度不超过剩余总额，拒绝时不分配该项正文。负额度或超过硬上限返回InvalidLimit；条目或正文超出本代额度返回SnapshotLimit。构造可能在已完成部分复制后拒绝，届时清除这些私有副本，已有快照和输入容器保持原状。额度不包含宿主持有的输入、先前快照或返回副本，不代表全部运行内存上限。

快照正文在构造之后不可更新。Copy命中返回独立副本与true；合法ID未命中返回`nil, false, nil`，不当作故障或恢复。无效ID拒绝，nil、零值和已经销毁的快照返回Destroyed。`IDs(ctx)`显式返回按ASCII字节排序的独立身份列表，不返回摘要。默认格式化和结构化日志只显示代号、条目数、总长与销毁状态；JSON不序列化内部字段。

`candidate.ChangedIDs(ctx, previous)`用内部SHA-256摘要比较材料，返回按ASCII字节排序的新增、移除和正文变化ID，最多2048项。相同字节不因代号变化而列入；相同代号的不同正文仍会列入。这个比较采用摘要相等语义，不是签名、来源授权、轮换提交或恢复旧代操作资格的证据，摘要没有公开读取入口。

比较分别在短读锁内捕获两份私有索引，解除锁后逐项比较，不同时持有两代锁。已经取得的索引不受之后Destroy影响，因此比较可能在任一原快照销毁之后返回历史比较结果。Copy也可能先取得副本，再在同步日志完成后交付；宿主不能用Destroy替代在途调用排干。

复制SecretSnapshot句柄共享同一个存储与销毁资格。Destroy整体覆盖所有正文、撤下摘要和目录，再在锁外记录完成；`Snapshot().Destroyed`只表示本对象已清除，Generation仍保留。原输入容器、其它独立快照与调用方副本不受影响。需要请求范围的一致性时，宿主应先固定快照句柄，并在所有真实使用者结束后才销毁它。

## 受管读取与材料退役

`NewSnapshotOwner(ctx, source, options)`完整复制有效正代号的`SecretSnapshot`，形成独立私有存储；原快照可在构造成功后独立销毁，Owner关闭也不销毁原快照。正文预算`Bytes`默认16MiB、范围1至64MiB，整代复制前检查；条目上限沿用快照的1024项。`Uses`限制实际请求作用域，`Copies`限制全部作用域共享的实际复制调用，两者默认16、范围1至256。额度满立即返回`ErrSnapshotOwnerCapacity`，不建立等待队列。构造失败或异常不交付部分Owner。

```go
owner, err := nasecret.NewSnapshotOwner(ctx, snapshot, nasecret.SnapshotOwnerOptions{
    Bytes:  4 << 20,
    Uses:   32,
    Copies: 16,
})
if err != nil {
    return err
}

err = owner.Use(ctx, func(reader *nasecret.SnapshotReader) error {
    body, found, err := reader.Copy(ctx, "service/signing-key")
    if err != nil {
        return err
    }
    if !found {
        return errors.New("required signing material absent")
    }
    defer clear(body)
    return useSigningMaterial(body)
})
```

片段需导入`errors`；`useSigningMaterial`是宿主同步消费函数。宿主保存Owner供多个请求使用，停机或换代时调用`owner.Close(shutdownCtx)`，不得仅因示例中的一次Use结束就丢弃长期Owner。没有自动终结器或后台清理任务。

`Use`在调用业务回调前取得一份请求额度，`SnapshotReader`只提供固定`Generation`与`Copy`，不暴露材料存储或销毁能力。作用域内可以并发Copy；保存或复制Reader不会延长有效期。回调退出时先停止该Reader的新复制，再等待已经受理的Copy及其日志结束，随后完成请求终态日志并归还Uses。回调应自行等待启动的子操作；框架只跟踪实际进入的Copy，不跟踪宿主在读取后继续执行的额外工作。业务错误原样返回，panic与Goexit保持原控制流，实际名额仍会归还。

`Close`先永久关闭新Use准入；已经进入的作用域仍可读取同代材料，直到回调退出。所有实际请求、Copy及请求日志结束，并且首次关闭日志退出后，由最后使用者或首次关闭调用完成唯一清理。等待取消只结束当前等待，不取消原请求、不提前清除材料，也不要求等待者再次调用才能继续清理。同步日志和业务回调不能被等待context抢占；业务回调中应避免无期限地等待自身Owner关闭。

`Snapshot`只给代号、条目/正文规模、实际Uses/Copies、额度和关闭状态。`Closed`表示私有材料已经清除；`Close`成功还要求最终退役日志结束。关闭日志异常保留已清除事实，后来Close返回`ErrSnapshotOwnerClose`；其它无效调用、关闭准入与额度拒绝分别可用`errors.Is`识别`ErrSnapshotOwnerInvalid`、`ErrSnapshotOwnerClosed`和`ErrSnapshotOwnerCapacity`。

Copy交付的独立字节仍归调用方管理，不随Owner退役清除；正文总额不等于已交付副本或进程RSS上限。既有`SecretSnapshot.Destroy`仍立即销毁其自身存储，既有`ConfigStore.Load`仍是原借用视图；受管Owner不自动接管配置发布槽、文件重载或SecretRotator的材料寿命。宿主必须通过显式作用域接入，才能获得这里的真实读者退役保证。

## 显式消费者批次轮换

`NewSecretRotator(ctx, initial, participants)`以一个有效初始材料快照和固定`[]SecretRotationParticipant`构造协调器，不调用消费者、不读取外部来源、不创建后台任务。每个参与者声明稳定`ID`、确切依赖`Secrets`及非nil的`Prepare`函数；最多256个参与者，每项最多1024个依赖，全部ID原文字节累计最多1MiB。参与者ID和依赖ID沿材料的ASCII层级规则，各自不得重复。依赖可以跨参与者重复并分别计费，空依赖列表明确不参与变化准备。

`rotator.Rotate(ctx, candidate)`只接受严格递增的有效材料代号。同一协调器最多承担一个真实轮换，并发调用立即返回`ErrRotationBusy`，不另建等待队列。构造复制参与者列表、依赖和快照句柄，之后修改原变量不改变合同；它不复制材料正文、不取得材料销毁权。所有当前、候选及旧请求仍使用的材料，都必须由宿主保持存活。

每轮先用私有摘要计算全量新增、移除与正文变化，再按注册顺序准备依赖相交的参与者。Prepare取得完整候选的借用句柄和独立变化ID列表；改写这两个参数的变量不会影响后续参与者或最终发布身份。Prepare负责完成所有解析、校验、连接等可失败工作，不能提前改变当前消费者，不能Destroy借入材料，也不能重复交付同一可变候选对象。候选正文相同、代号更大时仍可发布新材料代际，未受影响的消费者不会重新准备。

Prepare返回`PreparedSecretRotation`，其合同如下：

| 动作 | 必须完成的工作 | 失败边界 |
| --- | --- | --- |
| Prepare | 完成全部可失败准备且保留旧运行态，返回一个候选拥有者 | 正常返回的非nil对象立即移交协调器，包括同时返回error；错误正文不传播 |
| Commit | 仅同步发布已经准备好的内存状态，不做解析、网络、磁盘、排干或其它可失败工作 | 不返回错误；异常视为本项结果不确定，不重试，不对本项调用Abort |
| Abort | 本地、非阻塞地放弃尚未进入Commit的候选，不补偿已提交状态 | 不返回错误；异常后的残留责任由参与者保留，协调器不假定已经回收 |

全部Prepare成功后复核取消、材料存活和停止准入，再进入同步提交。所有Commit按注册顺序正常返回后才推进`Current()`材料身份；首次提交取得资格后发生的取消或StopAdmission不会截断剩余提交。多个消费者的独立指针不是一个CPU原子操作，业务请求仍须固定自己的材料与消费者代际，不能把逐个读取可变全局解释为跨消费者原子视图。

准备失败或提交前取消时，已交付候选按相反顺序Abort，全部真正结束后才返回。Prepare异常前尚未交付的资源由该回调自行清理或保留；已经交付的前项仍会逆序放弃。一项Abort的panic或Goexit不会跳过其它未提交候选。准备、提交、放弃或终态日志异常会先进入永久保护态，停止新轮换；原panic/Goexit继续传播，`Wait`随后返回`ErrRotationAbnormal`。Commit已经进入的项目不再拥有Abort资格，未进入的其余候选继续逆序放弃；不能把这一结果描述成全批回滚。

`SecretRotationReport`保留前后代号、变化数、已准备、已提交、已放弃及异常调用数。`Published`只在全部Commit和材料指针发布完成后成立，之后日志异常不会撤销它。`Snapshot().Last`在终态日志之前保存本批事实；`Failed`时`Current()`只表示最后完整发布的材料，不能据此断言所有消费者仍与它一致。宿主须按业务风险处理部分提交，不得通过创建另一个协调器掩盖未知结果。

停机先调用`StopAdmission()`，再用`Wait(ctx)`等待真实轮换、Abort和终态日志结束。取消等待不终止回调，不释放实际名额；若回调违反合同阻塞，InFlight保持true，宿主必须继续保留它所用的依赖。未停止准入时Wait只是当前空闲观察，之后仍可能开始新轮换。协调器不自动Destroy任何材料、不关闭已提交资源，也不判断旧请求何时退出；这些退役责任须由具体消费者和宿主安排。

```go
rotator, err := nasecret.NewSecretRotator(ctx, initial, []nasecret.SecretRotationParticipant{
    {
        ID:      "service/signing",
        Secrets: []string{"service/signing-key"},
        Prepare: prepareSigningState,
    },
})
if err != nil {
    return err
}
report, err := rotator.Rotate(ctx, candidate)
```

示例中的Prepare必须满足上述返回接口，initial和candidate由宿主独立准备并持有。该协调器只覆盖明确加入协议的消费者，不自动轮换SQL、Redis、Kafka、JWT、TLS或其它资源，也不自动接入napp文件重载或配置发布槽。

## 错误与观测

使用`errors.As`取得`*nasecret.SecretError`，通过Kind读取固定分类，通过ID显式取得有效的业务关联身份。无效ID不会保存在错误中；context取消与期限保留对应错误身份。默认错误文本、详细格式化及结构化日志都不输出ID、材料正文或摘要。

SecretBytes的默认格式化只显示类型、长度与销毁状态，JSON序列化不输出内部字段。安全格式化不阻止宿主显式记录Copy得到的明文，调用方仍须维持敏感数据边界。

组件借用`nalog.For("nasecret")`，由宿主初始化和关闭日志。来源读取完成、文件计划准备、完整加载、provider注册/绑定/读取、混合来源完成、解码完成、整代准备完成与主动销毁为INFO；容量、已知来源变化、已销毁读取和等待期限为WARN；非法规格、来源读取或关闭失败、解码失败、空材料和异常退出为ERROR；取消为INFO。来源读取、文件计划与加载、provider各阶段、混合来源、真实关闭、单材料解码、单材料复制、整代构造、快照读取及变化比较各有固定有界失败门禁，保留抑制数与恢复事件，正常复制和比较不逐次记录。来源事件只含固定类别、数量和成功字节规模，不展开Root、Reader、adapter、定位符或底层错误；失败时不把计数解释为已消费正文总量。准备完成不表示业务资源已经发布。

清除状态先于日志，存储锁不跨context调用或日志I/O。同步输出属于原调用的真实责任，取消不能把输出从原调用分离；宿主应把日志系统的关闭排在所有使用者真正退出之后。
