# nabase

提供通用响应结构、日期辅助及[共享HTTP客户端](httpclient/README.md)。响应与日期工具不创建后台任务或外部资源；`nasa/nabase/httpclient`显式借用共享传输和可选发现后端，支持普通远程请求与注册发现调用。

## 响应壳

`BaseResponse[T]` 通过 `Ok(data)`、`Err[T](code, message)` 构造，`WithAes` 填写协议字段。业务码不是 HTTP 状态码；宿主负责 HTTP status、错误脱敏和内容协商。返回成功壳不证明数据库已经提交。

## 日期与配置

`date.Format`、`Parse`、`ParseAuto` 接受毫秒时间及支持的日期模式；`FormatOffset`、`ParseOffset` 可显式指定 Location。默认格式化使用 GMT+8，并非主机时区。`OffsetHours` 创建固定偏移，不含夏令时规则。

`AddDays` 等固定单位使用毫秒长度，`AddMonths`/`AddYears` 按日期规则移动；日期区间通过 `AllDays`/`AllMonths` 枚举。宿主限制区间长度以约束结果内存。输入模式使用本包支持的 Java 风格模式，不是任意 Go layout，也不承诺覆盖所有模式字母。

## 边界与观测

`date.SystemClock` 为本地期限和耗时提供单调时钟，为协议与审计提供 UTC 墙钟。墙钟可能回拨，分布式租约使用服务端权威时间。解析失败及算术溢出由相应入口报告。[日期与双时钟](date/README.md)

Go 的 Snowflake 位于 [nadis](../nadis/SNOWFLAKE.md)。Rust 中其它 nabase 工具不因包名一致自动出现在 Go。
