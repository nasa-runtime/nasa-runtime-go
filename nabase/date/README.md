# 日期与时间

导入 `nasa/nabase/date`，提供毫秒时间格式化、解析、固定单位加减与日历区间。默认使用 GMT+8；显式 Location 使用 `FormatOffset`/`ParseOffset`，固定偏移不含夏令时转换。

格式参数使用本包支持的 Java 风格模式，不能直接传入任意 Go layout。`ParseAuto` 仅识别支持的格式，失败返回错误，不猜测所有地区日期表示。

`AddMillis` 至 `AddWeeks` 按固定毫秒单位移动；`AddMonths` 和 `AddYears` 依据日历规则处理月末。`AllDays`、`AllMonths` 生成结果集合，宿主限制区间长度，避免一次构造过多字符串。解析、范围与溢出失败必须传播。

`NowMs` 读取墙钟，可能回拨；请求预算、租期和耗时使用 Go context 与单调时间。无配置加载器、连接、后台任务或关闭流程。

[基础组件](../README.md) · [源码格式合同](date.go)
