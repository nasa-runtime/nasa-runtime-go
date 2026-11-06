package naml

import "log/slog"

// Files 业务作用：显式提供全部文件槽位，使宿主同时观察当前文件与未命中候选的新增。
// 参数说明: 无。
// 返回：按原装配顺序排列的独立切片；前 BaselineSlots 项是原基线，包含全部 profile 候选，nil 接收者为 nil。
func (p *WatchPlan) Files() []WatchFile {
	if p == nil {
		return nil
	}
	return append([]WatchFile(nil), p.files...)
}

// Patterns 业务作用：显式提供通配声明及其同次目录观察，以发现命中集合的新增和删除。
// 参数说明: 无。
// 返回：原声明顺序的独立切片，包括零命中与缺失目录；nil 接收者为 nil。
func (p *WatchPlan) Patterns() []WatchPattern {
	if p == nil {
		return nil
	}
	return append([]WatchPattern(nil), p.patterns...)
}

// Report 业务作用：交付完整观察需求规模，不把计划成功视为监听已经安装。
// 参数说明: 无。
// 返回：独立报告；nil 接收者为零报告，没有当前文件系统健康或应用状态含义。
func (p *WatchPlan) Report() WatchPlanReport {
	if p == nil {
		return WatchPlanReport{}
	}
	return p.report
}

// Input 业务作用：提供已冻结的路径、格式及可选策略供受控来源监测。
// 参数说明: 无。
// 返回：独立声明值，路径可能敏感，不获得文件访问权限。
func (f WatchFile) Input() FileInput {
	return f.input
}

// Evidence 业务作用：区分已读文件与明确缺失的计划槽位，保留同次真实文件证据。
// 参数说明: 无。
// 返回：不可变证据；nil 表示本槽位当时缺失，不表示现在仍缺失。
func (f WatchFile) Evidence() *FileEvidence {
	return f.evidence
}

// ImportIndex 业务作用：将目录观察关联回原始 imports 声明，避免零命中导致位置漂移。
// 参数说明: 无。
// 返回：从0开始的声明序号；零值对象不是有效观察声明。
func (p WatchPattern) ImportIndex() int {
	return p.index
}

// Path 业务作用：向有权宿主提供原通配路径，供建立目录与文件名监测条件。
// 参数说明: 无。
// 返回：根内通配路径，不展开成当前命中列表，不解析绝对路径或符号链接别名。
func (p WatchPattern) Path() string {
	return p.path
}

// Optional 业务作用：保留声明允许零命中的策略，避免宿主把缺失解释为已关闭观察。
// 参数说明: 无。
// 返回：原声明可选标志，不代表任何已命中文件可忽略读取失败。
func (p WatchPattern) Optional() bool {
	return p.optional
}

// Snapshot 业务作用：提供完整目录扫描对应的有序命中及明确缺失状态。
// 参数说明: 无。
// 返回：不可变目录快照；零值声明为 nil，快照不证明当前目录仍有效。
func (p WatchPattern) Snapshot() *DirectorySnapshot {
	return p.snapshot
}

// String 业务作用：阻止默认格式化展开观察路径、预算或文件证据。
// 参数说明: 无。
// 返回：固定类型标识。
func (p WatchPlan) String() string {
	return "naml.WatchPlan{}"
}

// GoString 业务作用：使详细格式化保持观察材料脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (p WatchPlan) GoString() string {
	return p.String()
}

// LogValue 业务作用：阻止结构化日志反射观察需求和来源证据。
// 参数说明: 无。
// 返回：固定类型标识。
func (p WatchPlan) LogValue() slog.Value {
	return slog.StringValue(p.String())
}

// String 业务作用：阻止默认格式化展开观察路径、预算或文件证据。
// 参数说明: 无。
// 返回：固定类型标识。
func (p *WatchPlanner) String() string {
	return "naml.WatchPlanner{}"
}

// GoString 业务作用：使详细格式化保持观察材料脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (p *WatchPlanner) GoString() string {
	return p.String()
}

// LogValue 业务作用：阻止结构化日志反射观察需求和来源证据。
// 参数说明: 无。
// 返回：固定类型标识。
func (p *WatchPlanner) LogValue() slog.Value {
	return slog.StringValue(p.String())
}

// String 业务作用：阻止默认格式化展开观察路径、预算或文件证据。
// 参数说明: 无。
// 返回：固定类型标识。
func (f WatchFile) String() string {
	return "naml.WatchFile{}"
}

// GoString 业务作用：使详细格式化保持观察材料脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (f WatchFile) GoString() string {
	return f.String()
}

// LogValue 业务作用：阻止结构化日志反射观察需求和来源证据。
// 参数说明: 无。
// 返回：固定类型标识。
func (f WatchFile) LogValue() slog.Value {
	return slog.StringValue(f.String())
}

// String 业务作用：阻止默认格式化展开观察路径、预算或文件证据。
// 参数说明: 无。
// 返回：固定类型标识。
func (p WatchPattern) String() string {
	return "naml.WatchPattern{}"
}

// GoString 业务作用：使详细格式化保持观察材料脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (p WatchPattern) GoString() string {
	return p.String()
}

// LogValue 业务作用：阻止结构化日志反射观察需求和来源证据。
// 参数说明: 无。
// 返回：固定类型标识。
func (p WatchPattern) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
