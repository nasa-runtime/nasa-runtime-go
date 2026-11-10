# nalog

提供基于 slog 的控制台输出、文件滚动、级别调整和配置候选安装。导入 `nasa/nalog`，日志资源由宿主集中初始化与关闭。

## 初始化与使用

简单控制台使用 `Init()` 或 `InitWithDefault(level)`。`SetLevel` 调整运行级别。需要文件配置时使用 `DefaultLogConfig`、`TryBootstrap` 得到 `LogManager`，再 `Apply(config, context)`；返回错误的入口适合启动阶段拒绝无效路径。

`LogContext` 明确路径缺失时是仅控制台还是使用应用目录，不从组件名推断磁盘位置。`NewFileLogConfig(dir)` 可配置单文件大小、保留天数、总大小、错误文件分流和启动清理。

## 配置与运行

`LogConfig` 支持 YAML 解码，`Resolve` 给出最终配置与路径来源，但本组件不负责读取整个应用配置文件或全局热更新。`ParseByteSize` 解析支持的容量表达式，具体字段以 [config.go](config.go) 为准。

异步写入和滚动会使用进程与磁盘资源，宿主为日志目录设置访问权限、磁盘预算和归档备份策略。不要将 token、连接串、业务 payload 或原始 panic 自动写入日志；日志属性也应脱敏。

## 组件入口与级别

组件使用 `nalog.For("napart")` 建立 logger，再调用其 Info、Warn、Error 或带 context 的方法。该入口直接使用 nalog 的共享输出配置、稳定 `component` 属性和 logger 来源，不依赖其它代码对 slog 默认 logger 的替换；For 不打开文件、不取得关闭责任。名称应为固定组件或模块标识，非法名称在构造时拒绝，禁止用用户 ID 等动态值创建来源类别。With/WithGroup 继续保留字段作用域与真实调用行号。

`log.level` 支持全局级别和 `target=level` 覆盖，例如 `info,napart=debug,napart.worker=error`。目标按最长字符串前缀匹配，相同目标最后一次定义生效；没有全局指令时未匹配来源关闭。只写目标名或 `target=` 表示该目标启用 TRACE；名称和数字 `off/0`、`error/1`、`warn/2`、`info/3`、`debug/4`、`trace/5` 对应同一阈值。OFF 对自定义高数值级别也保持关闭。

For 创建的 logger 使用指定组件名匹配；直接使用全局 slog 时按实际调用包匹配，例如 `nasa/napart`。应用配置的空 level 默认 INFO；显式 `TrySetLevel("")` 则关闭全部来源。`TrySetLevel` 完整验证后替换规则，非法配置保留原规则。Go 没有 Rust span 的动态字段过滤模型，包含 span/字段条件的指令明确返回 `ErrUnsupportedFilter`，不会部分生效。表达式上限为 16 KiB、128 段，每个目标名最多 256 字节；不按实际来源建立无界匹配缓存。

启动入口 `Init`、`InitWithDefault` 和 `TryBootstrap` 使用有效 `RUST_LOG` 覆盖启动默认级别；变量存在但为空表示关闭全部来源，未设置则采用默认值。非法环境语法或非 UTF-8 值回退到默认规则，产生不含环境原文的有限 WARN 和恢复 INFO。`TryBootstrap` 仍先验证配置中的格式、pattern 和默认级别；环境值使用尚不支持的 span/字段过滤时返回 `ErrUnsupportedFilter` 并保留原输出，兼容 `InitWithDefault` 则回退并告警。

`InitWithDefault` 只在首次安装时发布规则；后续调用保持已有实例。每次显式 `TryBootstrap` 都重新裁决启动配置与环境。`Apply`、`ApplyConfig` 和 `TrySetLevel` 使用显式规则覆盖启动结果，不再次读取环境；`PrepareOutputRules` 也只编译显式规则，直到其候选成功 Install 才改变输出。仅修改环境变量不会自动热更新日志。启动告警在规则发布之后输出，独立诊断不持输出锁。

## 文本与 JSON

`log.format` 仅接受 `nasa` 或 `json`，缺省为 `nasa`。默认文本 pattern 输出毫秒时间、五字符级别、可选任务标识、logger 与行号、消息。没有任务标识时，级别后直接显示logger，不添加线程或goroutine名称占位。logger 默认来自真实调用包，行号来自事件调用点。

控制台在支持的系统上查询真实终端能力，管道、普通文件和 `/dev/null` 不上色。文本中 TRACE 暗色、DEBUG 青色、INFO 蓝色、WARN 黄色、ERROR 粗红，logger 区域为青色；文件颜色只由 `log.color` 决定。Windows 需要宿主已开启虚拟终端处理；无法查询终端的平台保持纯文本。

### 业务任务标识

Go goroutine没有内置名称。业务可显式用`WithTaskID`将标识放入context，并用`InfoContext`、`WarnContext`、`ErrorContext`或`Log`传给logger：

```go
taskCtx, err := nalog.WithTaskID(ctx, "order-42")
if err != nil {
    return err
}
nalog.For("orders").InfoContext(taskCtx, "task started")
```

默认文本有标识时显示`[INFO ] [order-42] orders[行号] - task started`，任务栏在启用颜色时为洋红。没有标识、空串或精确`unnamed`时整栏省略，不留下空括号、额外空格或空颜色序列。JSON仅在有标识时添加顶层`task_id`，不生成线程字段。`TaskID(ctx)`可显式读取原标识与是否存在。

标识最多`MaxTaskIDBytes`即128字节，要求合法UTF-8、无控制字符、方括号或首尾空白；不裁剪或规范化其它身份。非法标识返回`ErrInvalidTaskID`，nil原context返回`ErrLogContext`。空串或`unnamed`可在子context中清除继承标识；子context保留原取消、期限及其它值，取消不会抹掉已附加的日志标识。任务身份只用于观测，不授予业务权限，也不存入全局goroutine映射。

`Info()`等不带context的方法不会自动发现业务context；任意字符串键的`context.WithValue`也不会自动成为标准任务标识。自定义文本pattern可用`%task`插入完整可选栏位，包含方括号、按需颜色和尾空格；省略`%task`的显式pattern不添加该栏。`%thread`仅输出同一任务标识原值，无标识时为空，显式外围文字仍按自定义pattern原样渲染。

格式声明在安装前完整校验。`Parse` 及所有配置入口只接受 UTF-8，原文最多16 KiB、编译节点最多4096个、颜色包装嵌套最多32层；`%level` 的单个对齐宽度最多4096，整份格式声明的宽度累计最多64 KiB。`%logger{N}` 只接受0..4096的非负字符上限，0输出空名称，负号（包括 `-0`）拒绝。宽度在乘加之前检查，超大整数不会退化为省略宽度。

超过这些固定额度返回 `ErrPatternLimit`；经 LogConfig.Resolve 等入口时也可用 errors.Is 匹配 ErrInvalidPattern。拒绝发生在文件准备和运行输出修改之前，两种编码模式均执行同一门禁。节点和填充额度只限制格式配置自身的工作量，不是消息、属性、日期输出、编码缓冲或进程内存的总量保证。实际文件记录仍受独立的单条字节和队列容量限制。

JSON 每条事件是一行对象，包含 `time`（带时区的 RFC3339Nano）、`level`、`logger`、`line`、`message` 和 `fields`。所有目标均禁止 ANSI 着色，消息中的换行和控制字符转义后仍属于同一条记录。`pattern` 只影响文本，但无效 pattern 在两种模式中都拒绝，避免切换后出现潜在无效配置。

`With(...)` 属性在附加时求值并冻结；`WithGroup(...)` 只建立后续属性作用域，不改变来源。JSON 的 `fields` 保留嵌套分组、整数、浮点、布尔和 null；duration 为纳秒整数，时间为 RFC3339Nano 字符串，其它对象按 Go JSON 规则编码，error 使用其消息。文本以完整分组路径追加 `key=value`，必要时加引号。多次 With 不丢失同组字段，派生 logger 的并发使用互不改变属性。用户字段位于独立的 fields 对象，无法覆盖事件级别或来源；同一作用域的重名用户键保留原顺序，应由调用方避免重复。

LogValuer 每次附加或记录只求值一次，不随输出目标数量重复执行。求值、对象编码都在输出锁外执行；回调不得无限阻塞。循环惰性值、超过 64 层的分组、panic 和不能编码的字段使用稳定 `!ERROR:` 标记，不打印 panic 正文。字段冻结不等于脱敏，业务仍须选择适合记录的属性。

```yaml
log:
  level: info
  format: nasa
  path: /usr/local/logs/example-app
  max_file_size: 100MB
  total_size_cap: 1GB
  max_history_days: 7
  clean_history_on_start: true
  split_error_file: true
  color: false
```

除 `format` 为 Go 扩展外，上述配置节点沿用 Rust 的字段与单位。应用配置层应先展开 `${ENV:default}` 和嵌套属性占位符，再交给 LogConfig；nalog 不自行读取应用 YAML 或展开占位符，启动入口仅按上述规则读取 `RUST_LOG`。

YAML 接受以下字段别名。一个规范字段及其任一别名不能同时出现，即使值相同或其中一个为 null；冲突和类型错误不会部分覆盖原配置。

| 规范字段 | 别名 |
| --- | --- |
| max_file_size | maxFileSize |
| total_size_cap | totalSizeCap |
| max_history_days | maxHistory |
| clean_history_on_start | cleanHistoryOnStart |
| pattern | log_pattern、logPattern、LOG_PATTERN |

容量接受非负 YAML 整数或容量字符串，不把浮点截断为整数；带引号的容量按十进制文本和单位解析。MiB 字段和保留天数只接受 YAML 整数，布尔字段只接受 YAML 布尔，不能使用带引号数字或 `yes`。文本字段保留标量原文，可选字段的 null 表示未设置；非可选的 level/format 保留 null 的字面文本，仍需通过后续级别与格式校验。

值锚点最多展开 64 层，解码结果不共享可变字段；`<<` 合并键明确拒绝，未知字段沿用忽略语义，不表示其能力已实现。应用配置层必须确认整个 log 节点是映射：yaml.v3 会对整体 null 跳过自定义解码，不能靠 LogConfig 拒绝该输入。

启用文件的 `LogConfig` 容量必须落在 `1..MaxInt64` 字节范围，兼容 MiB 字段在乘法前检查负值与溢出；显式字节字段仍优先于对应 MiB 字段。`ParseByteSize` 将数字本身超界和单位乘法超界都返回为 `ErrSizeOverflow`，负值及不支持的格式为 `ErrInvalidSize`。没有启用文件时不解析未使用的文件容量。

`Resolve` 和 `ResolveFile` 对空配置或空上下文返回 `ErrLogConfig`；未知 `MissingPathPolicy` 返回 `ErrInvalidPathPolicy`，即使已提供显式路径也不会忽略非法策略。解析错误发生在文件准备和输出交接之前，保留原来的文件、格式和级别。

## 文件滚动与保留

活动文件为 `info.log` 和可选的 `error.log`。info 接收通过当前级别过滤的全量事件，error 另存 ERROR 事件的副本；ERROR 不是从 info 中移走。默认单文件阈值为 500 MiB、保留 30 天、每类归档上限 30 GiB，启动清理和错误分流默认开启，文件颜色默认关闭。

每次写入前检查本地日期与文件大小：跨日或已有内容加本次记录超过阈值时，归档为 `info_YYYY-MM-DD.i.log` 或 `error_YYYY-MM-DD.i.log`，然后写新的活动文件。空文件接纳完整首条，即使单条超过阈值也不拆分，后续写入再触发滚动。没有独立目录扫描计时器；无新写入时不主动滚动或清理。

候选文件打开只验证可写，不提前移动或清理旧日志。首次实际写入重新取得活动路径的句柄、大小、修改日期和归档序号，避免使用候选打开后已经被旧 writer 滚动的文件。开启启动清理时在此阶段清理；每次滚动后也执行保留策略。进程内配置交接会先撤下旧文件输出，等待旧 writer 实际关闭，再启用候选；宿主仍须保证其它进程没有同时写入该目录。

首次激活失败时不会向未复验的候选句柄追加。滚动在改名前失败时，原活动文件仍可承接本次记录；改名成功后旧句柄只保留同步与关闭责任。新活动文件重开失败时，本次记录计为写入失败，后续写入重试活动路径，不继续追加已归档的文件，也不重放失败记录。重开成功后才记录滚动完成并执行清理；无新写入时不自动重试。

保留策略先删除早于保留日期的归档，再按日期和序号从旧到新约束字节。info/error 分别核算，活动文件不计入归档上限，该配置不是整个目录大小的硬保证。归档总量使用宽计数，不因多文件相加溢出而跳过删除；删除失败的文件继续计入总量。只有对应类别、数字日期及序号规则的普通文件参与清理；目录、符号链接和其它命名文件保持原状。目录扫描、删除或滚动失败不等于策略已经达标；序号耗尽明确拒绝继续归档，不回绕覆盖。

保留天数按本地日历计算，不按固定小时数跨越夏令时。非负 int64 天数不会因转换或日期回绕而提前删除；范围早于四位归档年份下界时不按年龄删除，独立的归档字节预算仍然生效。零天保留当前日期及之后的归档。

## 配置交接

`Apply`、`ApplyConfig` 和 `TryEnableFileLoggingWith` 共用进程内串行交接：先准备完整候选，再停止旧文件准入并等待真实 Write/Sync/Close，最后整体发布格式、级别、颜色和两个文件目标。一条事件使用同一份配置；文件队列仍独立计费，某个目标过载可能只拒绝该目标的副本。

准备或解析失败保持旧输出。排干期间只输出控制台；旧文件关闭失败会撤销候选，返回错误并保持控制台，不能将失败交接报告为成功。一次最多存在旧实例和一个候选，不在锁外积累候选循环；并发交接立即返回 `ErrLogBusy`。这些配置 API 同步等待真实关闭，存储长时间不返回时交接也不会完成，宿主应串行调用并保留调用责任。

`LogManager` 复制句柄共享状态。`CloseContext(ctx)` 停止后可重复等待，超时不允许再次 Apply；正在更新时返回 `ErrLogBusy`，表示这次关闭尚未受理。`DisableFile()` 仅停止自己持有的文件，之后仍可 Apply；旧 manager 关闭不会撤下另一实例已经安装的输出。`Snapshot()` 可在排干期间观察最近成功安装的文件责任。直接操作共享 slog 默认 logger 会影响整个进程，应由宿主统一负责。

## 完整文件配置候选

`manager.Prepare(ctx, &cfg, &location)` 在应用发布锁外解析完整 LogConfig，打开候选文件并创建有界 writer；返回的 PreparedLogConfig 提供 Install、Release 和 Snapshot，直接满足 napp.ConfigPreparedResource。准备不停止当前文件、不滚动或清理归档，也不再次读取 RUST_LOG。显式配置文本与路径上下文合计最多64 KiB，过滤表达式和pattern仍受各自额度限制；非法UTF-8、身份耗尽或无效配置在创建文件前拒绝。

全进程只允许一个尚未释放的文件候选。名额在打开文件前预留，覆盖准备、安装、真实回收及同步结果日志；同manager和其它manager的完整文件更新均返回ErrLogBusy，纯规则候选Install也暂时拒绝。准备失败或异常退出由原调用真实关闭已创建文件，再归还名额；实际文件I/O及日志可能超过ctx期限。

`prepared.Install()` 只在短锁立即可得且完整输出基线仍一致时交换规则、颜色、文件队列和manager的当前guard，不做I/O、日志、旧文件停止或等待。争用返回ErrLogBusy，基线变化返回ErrLogCandidateStale。取得候选名额后的第一次安装尝试即消耗发布资格，后续调用返回ErrLogCandidateConsumed；未取得候选锁的争用不会消耗机会。宿主仍须把Install放入自己的共享发布门禁，并统一管理全局setter。

成功安装后，事件立即按新规则进入新文件队列。每份新writer的首次实际写入必须等全部旧writer的Write、Sync、Close和终态诊断真正结束；即使只启用一份新文件，也要等两份旧文件。等待中的记录仍占固定数量及字节额度，过载会明确拒绝。`manager.Snapshot()`中的WaitingForPredecessor表示已有记录正在等前代；没有排队记录时该字段为false，不代表旧文件已结束。旧文件退出后，新writer重新打开活动路径再写入，避免向准备期间已被旧writer滚动的归档追加。

无论安装成功、拒绝还是放弃，都必须在发布锁外调用 `prepared.Release(cleanup)`。安装成功时它停止并等待旧文件；未安装时只关闭候选文件，保持原输出。Release开始后永久撤销剩余安装资格；等待超时保留原候选和唯一名额，调用者必须继续保管并重试。当前已安装文件归manager持有，Release不会关闭它。没有额外转发或回收worker，也不自动回滚已经发布的路由。

Snapshot.Installed是路由安装事实，不能解释为全部日志落盘；Releasing覆盖真实等待和结果输出，Released只在全部候选回收及结果输出结束后成立。回收已经结束但写入或关闭存在历史失败时，本次Release返回ErrLogRetirement，RetirementErr保留固定失败事实，之后重复Release返回nil；幂等成功不抹除历史错误。调用开始前取消可重试，已完成的释放优先于之后的取消。日志或底层关闭仍在执行时，不得因期限到达宣称Released。

准备、安装结论和回收分别按固定有限类别观察。安装结果延后到Release记录；超时和争用WARN、正常取消INFO、真实文件回收失败ERROR，准备及回收完成INFO。诊断不包含路径、材料或原始错误正文，控制锁不跨同步日志。默认格式化只显示类型名。

在FileConfigReloader中由目标Prepare返回此候选，框架在共享Gate内Install、门禁外Release。目标的Applied表示新路由已安装，回收期限或失败仍可能使reloader停止并保留待清理对象；应继续其Drain并检查候选RetirementErr。先排干配置驱动和reloader，再关闭日志manager。候选未释放时CloseContext返回ErrLogBusy且未受理关闭；无期限Close和DisableFile等待原持有者释放候选，不能代替Release。普通Apply保留前一节的同步交接行为。

## 输出规则候选

`PrepareOutputRules(ctx, OutputRules)` 在发布锁之外编译 Level、Format 和 Pattern，并捕获当前完整输出基线。空白 Level 使用 info，要关闭时明确传 off；Format 空白使用 nasa，Pattern 为 nil 时使用 DefaultLogPattern，显式空串仍表示空文本格式。调用结束后可以修改传入的 Pattern 变量，已准备候选不会随之改变。显式输入合计最多32 KiB，过滤表达式和pattern另受各自额度限制；每份候选有独立身份，身份耗尽后拒绝新增。这个入口不打开文件、不创建后台任务或内部候选队列。

```go
prepared, err := nalog.PrepareOutputRules(ctx, nalog.OutputRules{
    Level:  "info,napp=debug",
    Format: nalog.FormatJSON,
})
if err != nil {
    return err
}
```

`prepared.Install()` 可以放入宿主的同步发布门禁，也满足 napp.PreparedConfigApply。它只尝试取得候选锁、进程文件交接锁和输出锁；争用直接返回 ErrLogBusy，完整基线已经改变返回 ErrOutputRulesStale，拒绝均保持当时输出。取得候选名额后，成功或拒绝都消耗安装机会，后续调用返回 ErrOutputRulesConsumed；候选锁本身争用时没有取得名额，Snapshot.Attempted 仍说明是否已有一次安装。成功同锁交换级别、过滤器、格式和pattern，一条新路由事件观察完整规则。已经编码或进入文件队列的旧事件仍按旧格式完成。

安装不执行日志、文件I/O、旧writer等待或资源清理。现有 guard、颜色、路径、滚动和保留策略保持其原生命周期；只有现有文件owner能关闭文件。候选不控制其它入口将来的调用，宿主须统一 Bootstrap、Apply、TrySetLevel 等全局规则发布职责；基线检查只能拒绝已经发生的变更，不能替代应用的共享门禁。

无论是否调用Install及其成功与否，都应在发布锁之外调用 `prepared.Release(cleanup)`。它永久撤销剩余安装资格，解除候选对旧输出及编译材料的引用，并输出安装结论或放弃事件；不会撤销已安装规则或关闭文件。Release也满足 napp.ConfigPreparedResource，其nil结果只证明候选释放结束，安装成功必须看Install结果或Snapshot.Installed。调用开始前取消可重试，已经开始的同步输出不能被期限截断；Releasing保持到实际输出结束，Released之后重复Release成功。Snapshot.Err只保存已取得名额的首次安装错误。

准备、安装结论和释放分别使用固定有界故障门禁。安装错误延后到Release记录，独立Diagnostic不受新的级别过滤；正常准备、安装和放弃事件遵守当前级别。材料、路径和原始错误正文不进入这些事件。默认格式化候选只显示类型名，Snapshot只包含有限状态和固定错误。

本入口可作为 FileConfigReloader 的纯日志规则准备对象，宿主仍需声明其完整配置依赖和共享Gate。它不替换完整LogConfig文件资源；需要同时替换路径、颜色和滚动设置时使用前一节的完整文件配置候选。不要将含I/O与旧文件排干的 LogManager.Apply 直接包装成同步Install。

## 故障与关键事件

文件受理拒绝、滚动或历史清理失败使用 WARN；实际文件写入、异常退出和关闭失败使用 ERROR；重新受理、实际写入恢复、归档完成与历史删除使用 INFO。错误仅记录有限分类，不直接展开底层错误中的目录或正文。保留策略失败不代表写入失败，但可能无法满足磁盘预算；写入恢复不抹去先前失败计数或 Guard 中保存的错误。

`EventGate` 为一个固定故障来源保存限频状态。首次 Failure 立即允许输出，同一窗口内累计抑制次数，窗口到期再输出；实际成功后 Recovery 允许一条恢复日志，并交付尚未报告的抑制次数。零值窗口为 30 秒，`NewEventGate(interval)` 可设置正间隔。没有后台计时器或按历史 key 增长的索引；使用后不得复制，组件应为有限事件类别持有固定实例。返回的 Sequence 只表示该实例的观察顺序，可用于解释并发输出顺序；调用方负责将 Suppressed 和 Sequence 放入事件字段。`EventGate.Snapshot()` 可在不可恢复 owner 的终止汇总中读取剩余抑制数，不解除故障窗口。

`Diagnostic(...)` 专供日志基础设施故障或日志资源关闭期间使用，直接同步写 stderr，不进入文件队列，不做递归重试。它遵循当前 nasa/JSON 格式且不带 ANSI，绕过业务级别过滤以保留输出故障证据；常规业务事件继续通过 For 的 logger。component、operation、reason 为固定分类，额外属性放在 `fields.details` 中，无法覆盖诊断元数据。单条编码结果超过 1 MiB 时拒绝，格式化临时空间不受此字节阈值限制。

stderr 阻塞会延长当前同步调用，因此撤销准入、保护与取消等动作必须先于诊断。文件循环在退出异常时先停止准入，再报告原因，持续保留真实排干责任。诊断失败直接返回，并可通过 `DiagnosticSnapshot()` 的 Written/Failed 观察，不再尝试记录诊断自身的错误。正常文件日志与独立诊断都不是持久审计账本。

## 关闭与边界

保留 `Guard` 或 `LogManager` 并在业务收尾后 Close。`Guard.StopAdmission()` 撤下仍属于本实例的文件槽位，同时停止所有 writer；`Wait(ctx)` 观察同一份真实排干，`CloseContext(ctx)` 合并两步。超时后可继续等待，不提前释放仍在写入、defer 或 Sync/Close 中的责任。复制 guard 共享原状态，旧 guard 不能撤下新 writer。

每个文件默认限制 128000 条尚未裁决记录、64 MiB 正文字节和 1 MiB 单条正文，数量及字节同时包含正在写入的记录。受理时复制正文，过载立即拒绝，不在队列外无限等待磁盘。容量不包含格式化临时空间、SDK 或调用者数据，不是 RSS 上限；普通日志不是无损审计通道。

`Guard.Snapshot()` 分别提供 Info 与可选 ErrorFile 的容量和结果。每个文件满足 `Accepted = Written + Failed + Pending`，RejectedFull/RejectedSize/RejectedClosed 区分拒绝。Accepted 只证明受理，Written 只证明底层完整写入返回成功；短写或错误计 Failed，部分内容可能已经写出。Err 保留首个写入原因及关闭错误；panic/Goexit 停止准入，残余记录明确计失败，异常正文不进入结果。

Drained 只表示执行责任已经退出，需要同时检查 Err/Failed 判断输出结果。`CloseContext` 和 `Wait` 返回写入与关闭失败；兼容 `Close()` 持续等待但无返回值，错误仍可通过原 guard 观察。文件内部失败使用独立 stderr 诊断，避免递归写入已经失败的队列。`DisableFileLogging` 撤下全局文件输出并停止准入，宿主仍须等待原 guard。共享 slog 全局设置会影响进程内调用者，应避免多个组件分别抢占全局初始化。

日志成功写入不证明业务事务提交，也不提供安全审计账本。错误、队列压力、磁盘空间和最终配置由宿主观察，不自动接入 napp 的统一 exporter。

[运维](../docs/operations.md)
