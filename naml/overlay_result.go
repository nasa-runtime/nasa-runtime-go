package naml

import (
	"fmt"
	"log/slog"
)

// Tree 业务作用：交付可由宿主检查的独立覆盖树，不转移内部容器修改权。
// 参数说明: 无。
// 返回：原值可能敏感的树副本；普通映射不携带字面量身份，接续求值须使用 ResolveOverlaid。
func (d *OverlaidDocument) Tree() map[string]any {
	return copyValue(d.tree).(map[string]any)
}

// Origins 业务作用：解释本轮实际覆盖字段与原始环境名称的对应关系。
// 参数说明: 无。
// 返回：独立映射，名称可能敏感；不等同于文档来源历史或占位符实际访问关系。
func (d *OverlaidDocument) Origins() map[string]string {
	result := make(map[string]string, len(d.origins))
	for path, name := range d.origins {
		result[path] = name
	}
	return result
}

// Report 业务作用：提供不含材料的输入和覆盖成本摘要。
// 参数说明: 无。
// 返回：包含被覆盖输入和全部路径工作的独立统计。
func (d *OverlaidDocument) Report() OverlayReport {
	return d.report
}

// String 业务作用：避免普通格式化展开环境原值与字段名称。
// 参数说明: 无。
// 返回：仅覆盖项和工作节点数。
func (d OverlaidDocument) String() string {
	return fmt.Sprintf("naml.OverlaidDocument{entries:%d,work_nodes:%d}", d.report.Entries, d.report.WorkNodes)
}

// GoString 业务作用：让详细格式化保持覆盖材料保护。
// 参数说明: 无。
// 返回：仅规模描述。
func (d OverlaidDocument) GoString() string {
	return d.String()
}

// LogValue 业务作用：让结构化输出只观察覆盖规模。
// 参数说明: 无。
// 返回：不含环境或配置材料的属性组。
func (d OverlaidDocument) LogValue() slog.Value {
	return slog.GroupValue(slog.Int("entries", d.report.Entries), slog.Int("work_nodes", d.report.WorkNodes))
}
