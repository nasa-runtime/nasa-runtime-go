package naml

import "log/slog"

// Path 业务作用：向有权调用者提供已冻结的逻辑模式，不取得文件读取权限。
// 参数说明: 无。
// 返回：规范相对模式，可能含业务信息；nil 接收者返回空串。
func (p *FilePattern) Path() string {
	if p == nil {
		return ""
	}
	return p.path
}

// Directory 业务作用：提供唯一需要取得名称快照的逻辑目录。
// 参数说明: 无。
// 返回：根内相对目录，根目录为点号；nil 接收者返回空串，不打开或监听目录。
func (p *FilePattern) Directory() string {
	if p == nil {
		return ""
	}
	return p.directory
}

// IsGlob 业务作用：区分精确文件名和含有匹配运算符的规则。
// 参数说明: 无。
// 返回：文件名含星号或问号时为 true；nil 接收者为 false。
func (p *FilePattern) IsGlob() bool {
	return p != nil && p.glob
}

// Paths 业务作用：显式交付单个完整快照的有序逻辑路径，供宿主受控来源装配。
// 参数说明: 无。
// 返回：新切片，路径可能敏感；nil 接收者返回 nil，不证明路径存在、文件类型或实际身份。
func (e *PatternExpansion) Paths() []string {
	if e == nil {
		return nil
	}
	return append([]string(nil), e.paths...)
}

// Report 业务作用：提供名称快照的有限规模和保守工作计数。
// 参数说明: 无。
// 返回：独立计数，不包含文件名；nil 接收者返回零报告。
func (e *PatternExpansion) Report() PatternReport {
	if e == nil {
		return PatternReport{}
	}
	return e.report
}

// String 业务作用：避免默认格式化泄漏逻辑目录和模式原文。
// 参数说明: 无。
// 返回：固定类型标识。
func (p *FilePattern) String() string {
	return "naml.FilePattern{}"
}

// GoString 业务作用：使详细格式化保持模式材料脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (p *FilePattern) GoString() string {
	return p.String()
}

// LogValue 业务作用：阻止结构化日志展开内部目录和匹配文本。
// 参数说明: 无。
// 返回：固定类型标识。
func (p *FilePattern) LogValue() slog.Value {
	return slog.StringValue(p.String())
}

// String 业务作用：避免普通格式化展开全部命中路径。
// 参数说明: 无。
// 返回：固定类型标识。
func (e PatternExpansion) String() string {
	return "naml.PatternExpansion{}"
}

// GoString 业务作用：使详细格式化保持展开结果脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (e PatternExpansion) GoString() string {
	return e.String()
}

// LogValue 业务作用：只向结构化日志提供匹配规模，不输出名称。
// 参数说明: 无。
// 返回：名称数和命中数，不包含路径或模式。
func (e PatternExpansion) LogValue() slog.Value {
	return slog.GroupValue(slog.Int("entries", e.report.Entries), slog.Int("matches", e.report.Matches))
}
