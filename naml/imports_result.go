package naml

import "log/slog"

// Entries 业务作用：向宿主显式提供完整有序声明，避免修改切片改变已验证计划。
// 参数说明: 无。
// 返回：独立切片；其中 FilePattern 不可变，路径和远端标识需由宿主保护；nil 接收者返回 nil。
func (p *ImportPlan) Entries() []ImportEntry {
	if p == nil {
		return nil
	}
	return append([]ImportEntry(nil), p.entries...)
}

// Report 业务作用：提供声明解析的实际容量计数，不展开来源材料。
// 参数说明: 无。
// 返回：独立报告；nil 接收者返回零值，不代表实际文件或网络读取成本。
func (p *ImportPlan) Report() ImportReport {
	if p == nil {
		return ImportReport{}
	}
	return p.report
}

// Kind 业务作用：让宿主选择与固定来源类型一致的装配入口。
// 参数说明: 无。
// 返回：file 或 nacos；零值条目为空，不是已验证声明。
func (e ImportEntry) Kind() ImportKind {
	return e.kind
}

// Optional 业务作用：提供来源明确缺失时的候选策略，不放宽权限、格式或完整性要求。
// 参数说明: 无。
// 返回：仅允许忽略缺失的条目为 true。
func (e ImportEntry) Optional() bool {
	return e.optional
}

// Pattern 业务作用：向宿主提供已经冻结的根内文件选择规则。
// 参数说明: 无。
// 返回：文件条目的不可变规则；远端或零值条目为 nil，不取得实际文件访问权。
func (e ImportEntry) Pattern() *FilePattern {
	return e.pattern
}

// Format 业务作用：提供声明确定的唯一来源格式，避免按实际内容试探解码器。
// 参数说明: 无。
// 返回：文件声明必有格式，实际通配命中还需按各名称裁决；未显式给出远端 file_extension 时为空，须由远端适配器确定。
func (e ImportEntry) Format() SourceFormat {
	return e.format
}

// Remote 业务作用：将远端材料显式交给宿主适配器，而不在配置组件内创建网络连接。
// 参数说明: 无。
// 返回：裁剪后的 data_id、可选 group 和原始大小写扩展名；未声明的项及非远端条目为空，材料可能敏感。
func (e ImportEntry) Remote() (dataID, group, extension string) {
	return e.dataID, e.group, e.extension
}

// String 业务作用：避免普通格式化泄漏导入基目录和来源权限。
// 参数说明: 无。
// 返回：固定类型标识。
func (p *ImportPlanner) String() string {
	return "naml.ImportPlanner{}"
}

// GoString 业务作用：使详细格式化保持解析器材料脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (p *ImportPlanner) GoString() string {
	return p.String()
}

// LogValue 业务作用：阻止结构化日志反射导入权限和内部基目录。
// 参数说明: 无。
// 返回：固定类型标识。
func (p *ImportPlanner) LogValue() slog.Value {
	return slog.StringValue(p.String())
}

// String 业务作用：避免默认格式化展开完整导入计划。
// 参数说明: 无。
// 返回：固定类型标识。
func (p ImportPlan) String() string {
	return "naml.ImportPlan{}"
}

// GoString 业务作用：使详细格式化保持计划材料脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (p ImportPlan) GoString() string {
	return p.String()
}

// LogValue 业务作用：只向结构化日志提供声明规模，不展开来源条目。
// 参数说明: 无。
// 返回：声明数和通配规则数。
func (p ImportPlan) LogValue() slog.Value {
	return slog.GroupValue(slog.Int("declarations", p.report.Declarations), slog.Int("patterns", p.report.Patterns))
}

// String 业务作用：避免默认格式化泄漏文件模式和远端标识。
// 参数说明: 无。
// 返回：固定类型标识。
func (e ImportEntry) String() string {
	return "naml.ImportEntry{}"
}

// GoString 业务作用：使详细格式化保持条目材料脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (e ImportEntry) GoString() string {
	return e.String()
}

// LogValue 业务作用：向结构化日志提供有限类型和缺失策略，不携带材料。
// 参数说明: 无。
// 返回：固定来源类型和 optional 状态。
func (e ImportEntry) LogValue() slog.Value {
	return slog.GroupValue(slog.String("kind", string(e.kind)), slog.Bool("optional", e.optional))
}
