package naml

import (
	"fmt"
	"log/slog"
)

// Tree 业务作用：向宿主交付可继续求值的独立合并树。
// 参数说明: 无。
// 返回：完整容器副本；字段与原值可能敏感，由调用方保护。
func (d *MergedDocument) Tree() map[string]any {
	return copyValue(d.tree).(map[string]any)
}

// Sources 业务作用：让宿主核对本轮实际来源顺序及原始正文身份。
// 参数说明: 无。
// 返回：记录切片副本；名称和摘要只经显式访问取得，不代表文件身份或应用生效状态。
func (d *MergedDocument) Sources() []SourceRecord {
	return append([]SourceRecord(nil), d.sources...)
}

// Origins 业务作用：解释有效字段在本轮来源合并中的覆盖历史。
// 参数说明: 无。
// 返回：独立映射与序号切片；根路径为空，类型替换后的旧后代不保留，表达式依赖另由 Resolver 提供。
func (d *MergedDocument) Origins() map[string][]int {
	result := make(map[string][]int, len(d.origins))
	for path, sources := range d.origins {
		result[path] = append([]int(nil), sources...)
	}
	return result
}

// Report 业务作用：提供累计输入和有效树的有界规模。
// 参数说明: 无。
// 返回：独立统计值，被覆盖输入不会从累计成本退还。
func (d *MergedDocument) Report() MergeReport {
	return d.report
}

// String 业务作用：让普通格式化仅观察合并规模，避免泄漏来源和配置材料。
// 参数说明: 无。
// 返回：来源数量和有效节点数。
func (d MergedDocument) String() string {
	return fmt.Sprintf("naml.MergedDocument{sources:%d,nodes:%d}", d.report.Sources, d.report.ResultNodes)
}

// GoString 业务作用：让详细格式化沿用材料保护边界。
// 参数说明: 无。
// 返回：不含配置字段或来源的规模描述。
func (d MergedDocument) GoString() string {
	return d.String()
}

// LogValue 业务作用：让结构化日志只观察候选规模。
// 参数说明: 无。
// 返回：不含来源名称、原值或摘要的属性组。
func (d MergedDocument) LogValue() slog.Value {
	return slog.GroupValue(slog.Int("sources", d.report.Sources), slog.Int("nodes", d.report.ResultNodes))
}

// Name 业务作用：向有权调用者提供来源的原始记录名称。
// 参数说明: 无。
// 返回：可能敏感的名称，不执行文件或远端访问。
func (s SourceRecord) Name() string {
	return s.name
}

// Digest 业务作用：让宿主比较记录所对应的完整原文身份。
// 参数说明: 无。
// 返回：正文 SHA-256 副本，不是签名、语义摘要或运行态版本。
func (s SourceRecord) Digest() [32]byte {
	return s.digest
}

// String 业务作用：阻止来源记录的默认格式化展开名称和摘要。
// 参数说明: 无。
// 返回：本轮序号和原文字节数。
func (s SourceRecord) String() string {
	return fmt.Sprintf("naml.SourceRecord{id:%d,bytes:%d}", s.ID, s.SourceBytes)
}

// GoString 业务作用：让详细格式化保持来源材料保护。
// 参数说明: 无。
// 返回：仅序号与规模。
func (s SourceRecord) GoString() string {
	return s.String()
}

// LogValue 业务作用：向结构化日志提供脱敏来源规模。
// 参数说明: 无。
// 返回：只含序号与原文字节的属性组。
func (s SourceRecord) LogValue() slog.Value {
	return slog.GroupValue(slog.Int("id", s.ID), slog.Int("source_bytes", s.SourceBytes))
}

// String 业务作用：阻止待合并来源的默认格式化泄漏调用方名称。
// 参数说明: 无。
// 返回：是否携带已解析文档，不展开名称和正文。
func (s DocumentSource) String() string {
	return fmt.Sprintf("naml.DocumentSource{parsed:%t}", s.Document != nil)
}

// GoString 业务作用：让待合并来源的详细格式化保持脱敏。
// 参数说明: 无。
// 返回：仅文档是否存在。
func (s DocumentSource) GoString() string {
	return s.String()
}

// LogValue 业务作用：阻止结构化输出自动展开来源名称。
// 参数说明: 无。
// 返回：不含输入材料的文档存在属性。
func (s DocumentSource) LogValue() slog.Value {
	return slog.GroupValue(slog.Bool("parsed", s.Document != nil))
}
