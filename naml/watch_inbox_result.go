package naml

import "log/slog"

// Report 业务作用：提供确认票据对应的有限事件状态，不暴露可修改的票据身份。
// 参数说明: 无。
// 返回：独立报告；原因只描述待处理信号，确认不会证明后端健康、资源应用或来源权限。
func (n WatchNotice) Report() WatchSignalReport {
	return n.report
}

// String 业务作用：阻止默认格式化展开控制器内部唤醒状态。
// 参数说明: 无。
// 返回：固定类型标识。
func (i *WatchInbox) String() string {
	return "naml.WatchInbox{}"
}

// GoString 业务作用：使详细格式化保持控制器内部状态封装。
// 参数说明: 无。
// 返回：固定类型标识。
func (i *WatchInbox) GoString() string {
	return i.String()
}

// LogValue 业务作用：阻止结构化日志递归展开内部同步状态。
// 参数说明: 无。
// 返回：固定类型标识。
func (i *WatchInbox) LogValue() slog.Value {
	return slog.StringValue(i.String())
}
