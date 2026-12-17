# nabase

提供通用响应结构、日期、容量配置与[共享 HTTP 客户端](httpclient/README.md)。`nasa/nabase/httpclient` 显式借用共享传输和可选发现后端，支持普通远程请求与注册发现调用。

## 响应壳

`BaseResponse[T]` 通过 `Ok(data)`、`Err[T](code, message)` 构造，`WithAes` 填写协议字段。业务码使用有符号 32 位整数范围，HTTP 状态由宿主选定。显式空字符串和零值业务数据会随响应交付。

JSON 编码时业务码越界返回可由 `errors.Is` 识别的 `ErrBaseResponseJSON`。响应类型实现了 JSON 编解码方法。组合其它字段时使用命名字段，避免匿名嵌入提升这些方法而覆盖外层对象的编解码。JSON 解码要求有效业务码，支持命名对象和按 `code`、`msg`、`aes`、`data` 排列的数组。可选字段接受缺失或 `null`。命名对象识别精确字段名，未知字段允许扩展，同一已知字段重复时拒绝。响应字段校验失败返回 `ErrBaseResponseJSON` 并保留原接收值。

## 日期与配置

`date.Format`、`Parse`、`ParseAuto` 接受毫秒时间及支持的日期模式；`FormatOffset`、`ParseOffset` 可显式指定 Location。默认格式化使用 GMT+8，并非主机时区。`OffsetHours` 创建固定偏移，不含夏令时规则。

`AddDays` 等固定单位使用毫秒长度，`AddMonths`/`AddYears` 按日期规则移动；日期区间通过 `AllDays`/`AllMonths` 枚举。宿主限制区间长度以约束结果内存。输入模式使用本包支持的 Java 风格模式，不是任意 Go layout，也不承诺覆盖所有模式字母。

## 字节容量

`ParseByteSize` 接受十进制非负整数及可选的 `B`、`KB`、`KiB`、`MB`、`MiB`、`GB` 或 `GiB`。单位大小写按 ASCII 忽略，以 1024 换算。`ByteSize.Bytes()` 返回完整的 `uint64`。非法数字和单位返回 `ErrByteSizeInvalid`，单位换算越界返回 `ErrByteSizeOverflow`。

JSON 配置接受原生无符号整数或带单位字符串。YAML 配置接受非负有符号整数或容量字符串，超过 `int64` 的容量请加引号。需要检查 YAML 的显式空值时，可在解码为 `yaml.Node` 后调用 `UnmarshalYAML` 检查对应标量。

## 文本与环境变量

`IsBlank` 和 `IsNotBlank` 判断 Unicode 空白。`TrimToString` 裁剪两端空白。`OptionNonBlank` 与 `OptionTrimmed` 接受可空文本指针，缺省或纯空白时均返回空字符串和 false，有正文时分别保留原值或返回裁剪值。`NonBlank` 按同样规则校验并保留原文本，`TrimmedNonBlank` 返回裁剪后的内容。`NonEmpty` 允许空白正文，只检查长度。

`LookupEnvRelaxed` 先按原键读取，再按 `RelaxedEnvKey` 的结果读取。比如 `app.redis-url` 的宽松键为 `APP_REDIS_URL`。命中的有效 UTF-8 非空白值保留原格式。`EnvRelaxedOr` 在两个键均无有效配置时返回宿主提供的默认值。

## 翻译语言与引擎

`NormalizeTranslateLanguage` 识别常见语言标签和别名。输入含语言列表或权重时使用第一个语言标识，未知和空白返回 `en`。`TranslationCacheKey` 用归一后的语言与完整原文生成 `from->to:word`。

宿主实现 `TranslateEngine` 或提供 `TranslateEngineFunc`，再用 `NewFallbackTranslateEngine` 按优先级组合。回退链返回首个明确命中的非空白译文，并沿调用上下文停止后续尝试。

用 `NewTranslator` 创建独立翻译实例。初始关闭，使用 `SetEngine` 注入引擎和 `SetEnabled(true)` 启用。调用 `TranslateTo` 或 `TranslateFromTo`，空白、同语种和没有有效译文时保留原文。`PutAliases` 可以补充实例的语言声明。

成功译文进入当前内存缓存。同键未命中共用固定数量的排队位置，先完成的调用写入后，等待者即可复用译文。`SetCache` 可以更换实现，已经接纳的调用沿原缓存完成。`ReloadCache` 触发支持重载的缓存，默认内存实现清空当前条目。

## 边界与观测

`date.SystemClock` 为本地期限和耗时提供单调时钟，为协议与审计提供 UTC 墙钟。墙钟可能回拨，分布式租约使用服务端权威时间。解析失败及算术溢出由相应入口报告。[日期与双时钟](date/README.md)

Go 的 Snowflake 位于 [nadis](../nadis/SNOWFLAKE.md)。Rust 中其它 nabase 工具不因包名一致自动出现在 Go。
