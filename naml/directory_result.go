package naml

import "log/slog"

// Paths 业务作用：显式取得完整枚举中命中的有序根内路径。
// 参数说明: 无。
// 返回：独立切片，路径可能敏感；nil 接收者返回 nil，不证明文件类型、内容或身份。
func (d *DirectorySnapshot) Paths() []string {
	if d == nil || d.expansion == nil {
		return nil
	}
	return d.expansion.Paths()
}

// Report 业务作用：交付目录读取次数、明确缺失状态和匹配规模。
// 参数说明: 无。
// 返回：独立报告；nil 接收者返回零值，MissingDirectory 区分不存在与存在但零命中。
func (d *DirectorySnapshot) Report() DirectoryReport {
	if d == nil {
		return DirectoryReport{}
	}
	return d.report
}

// String 业务作用：避免默认格式化展开目录身份、名称或路径。
// 参数说明: 无。
// 返回：固定类型标识。
func (d DirectorySnapshot) String() string {
	return "naml.DirectorySnapshot{}"
}

// GoString 业务作用：使详细格式化保持目录快照脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (d DirectorySnapshot) GoString() string {
	return d.String()
}

// LogValue 业务作用：只向结构化输出提供枚举规模，不输出来源身份和材料。
// 参数说明: 无。
// 返回：读取次数、命中数与目录缺失标志。
func (d DirectorySnapshot) LogValue() slog.Value {
	return slog.GroupValue(slog.Int("read_calls", d.report.ReadCalls), slog.Int("matches", d.report.Pattern.Matches), slog.Bool("missing_directory", d.report.MissingDirectory))
}

// String 业务作用：阻止扫描器的普通格式化展开内部模式和根能力。
// 参数说明: 无。
// 返回：固定类型标识。
func (s *DirectorySource) String() string {
	return "naml.DirectorySource{}"
}

// GoString 业务作用：使详细格式化保持目录访问计划脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (s *DirectorySource) GoString() string {
	return s.String()
}

// LogValue 业务作用：避免结构化日志递归展开扫描器持有的来源权限。
// 参数说明: 无。
// 返回：固定类型标识。
func (s *DirectorySource) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
