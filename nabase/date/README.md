# 日期与时间

导入 `nasa/nabase/date`，提供毫秒时间格式化、解析、固定单位加减与日历区间。默认使用 GMT+8；显式 Location 使用 `FormatOffset`/`ParseOffset`，固定偏移不含夏令时转换。

格式参数使用本包支持的 Java 风格模式，不能直接传入任意 Go layout。`ParseAuto` 仅识别支持的格式，失败返回错误，不猜测所有地区日期表示。

`AddMillis` 至 `AddWeeks` 按固定毫秒单位移动；`AddMonths` 和 `AddYears` 依据日历规则处理月末。`AllDays`、`AllMonths` 生成结果集合，宿主限制区间长度，避免一次构造过多字符串。解析、范围与溢出失败必须传播。

`SystemClock` 的零值可直接作为 `MonotonicClock` 和 `UTCClock`。`MonotonicNow` 返回共用进程基准的相对时刻，适用于期限、TTL、退避与耗时。`UTCNow` 和 `NowMs` 读取可能回拨的墙钟，适用于协议时间窗和审计时间戳。分布式租约及 fencing 依赖原服务端的权威时间。

需要回放或自定义时钟时，实现对应接口并用 `NewMonotonicInstant` 交付同一基准的偏移。只在同一基准内比较和求差。用 `CheckedAdd` 取得准确期限，或用 `SaturatingAdd` 在可表达上限饱和，避免整数回绕。最大偏移由 Go `time.Duration` 表达范围决定。

[基础组件](../README.md) · [源码格式合同](date.go)
