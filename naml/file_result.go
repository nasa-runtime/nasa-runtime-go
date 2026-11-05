package naml

import (
	"log/slog"
	"os"
)

// Document 业务作用：向后续合并与求值阶段提供已完成读取和解码的不可变文档。
// 参数说明: 无。
// 返回：文档句柄，Tree 显式读取时继续复制容器；nil 接收者返回 nil。
func (d *FileDocument) Document() *ParsedDocument {
	if d == nil {
		return nil
	}
	return d.document
}

// Evidence 业务作用：将同次来源证据交给显式去重或候选复验流程。
// 参数说明: 无。
// 返回：不可变证据；nil 接收者返回 nil，不取得任何文件关闭权。
func (d *FileDocument) Evidence() *FileEvidence {
	if d == nil {
		return nil
	}
	return d.evidence
}

// Path 业务作用：向有权调用者提供声明路径以建立来源观察。
// 参数说明: 无。
// 返回：根内相对路径，可能含业务信息，不应用于公开日志；零值返回空串。
func (e FileEvidence) Path() string {
	return e.path
}

// Digest 业务作用：显式提供同次完整读取的原文身份，供受保护的候选比较。
// 参数说明: 无。
// 返回：原文 SHA-256 值副本，不适合公开日志或指标；零值证据不能用于复验。
func (e FileEvidence) Digest() [32]byte {
	return e.digest
}

// SameFile 业务作用：识别实际文件身份相同的符号链接或硬链接来源。
// 参数说明：
// - other：另一份已完成读取的证据。
// 返回：两个有效证据指向同一文件身份时为 true，不表示内容、路径或权限范围相同。
func (e FileEvidence) SameFile(other *FileEvidence) bool {
	return e.info != nil && other != nil && other.info != nil && os.SameFile(e.info, other.info)
}

// String 业务作用：阻止普通格式化展开来源路径和未校验的格式材料。
// 参数说明: 无。
// 返回：固定类型标识。
func (s FileInput) String() string {
	return "naml.FileInput{}"
}

// GoString 业务作用：使详细格式化保持文件计划脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (s FileInput) GoString() string {
	return s.String()
}

// LogValue 业务作用：避免结构化日志自动展开文件计划。
// 参数说明: 无。
// 返回：固定类型标识。
func (s FileInput) LogValue() slog.Value {
	return slog.StringValue(s.String())
}

// String 业务作用：阻止文件证据的默认输出泄漏路径、元数据或原文摘要。
// 参数说明: 无。
// 返回：固定类型标识。
func (e FileEvidence) String() string {
	return "naml.FileEvidence{}"
}

// GoString 业务作用：使详细格式化保持来源证据脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (e FileEvidence) GoString() string {
	return e.String()
}

// LogValue 业务作用：避免结构化日志自动展开来源指纹。
// 参数说明: 无。
// 返回：固定类型标识。
func (e FileEvidence) LogValue() slog.Value {
	return slog.StringValue(e.String())
}

// String 业务作用：防止文件文档的普通输出展开配置和证据。
// 参数说明: 无。
// 返回：固定类型标识。
func (d FileDocument) String() string {
	return "naml.FileDocument{}"
}

// GoString 业务作用：使详细格式化保持文件文档脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (d FileDocument) GoString() string {
	return d.String()
}

// LogValue 业务作用：阻止结构化日志递归展开文件文档。
// 参数说明: 无。
// 返回：固定类型标识。
func (d FileDocument) LogValue() slog.Value {
	return slog.StringValue(d.String())
}
