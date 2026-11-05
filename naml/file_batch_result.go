package naml

import "log/slog"

// Document 业务作用：向后续求值阶段提供全部文件成功装配的不可变文档。
// 参数说明: 无。
// 返回：完整合并文档；nil 接收者返回 nil，树与来源记录通过原文档方法取得独立副本。
func (b *FileBatch) Document() *MergedDocument {
	if b == nil {
		return nil
	}
	return b.document
}

// Evidence 业务作用：向有权调用者提供与合并来源序号一致的实际文件证据。
// 参数说明: 无。
// 返回：新切片，元素为不可变证据，不包含可选缺失；nil 接收者返回 nil。
func (b *FileBatch) Evidence() []*FileEvidence {
	if b == nil {
		return nil
	}
	result := make([]*FileEvidence, 0, len(b.observations)-len(b.missing))
	for _, evidence := range b.observations {
		if evidence != nil {
			result = append(result, evidence)
		}
	}
	return result
}

// MissingPaths 业务作用：显式交付可选缺失声明，供宿主建立后续来源观察。
// 参数说明: 无。
// 返回：按计划顺序排列的新切片，路径可能敏感；nil 接收者返回 nil，不取得监听或发布权。
func (b *FileBatch) MissingPaths() []string {
	if b == nil {
		return nil
	}
	return append([]string(nil), b.missing...)
}

// String 业务作用：阻止默认格式化展开批次配置、来源与缺失路径。
// 参数说明: 无。
// 返回：固定类型标识。
func (b FileBatch) String() string {
	return "naml.FileBatch{}"
}

// GoString 业务作用：使详细格式化保持批次材料脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (b FileBatch) GoString() string {
	return b.String()
}

// LogValue 业务作用：防止结构化日志递归展开批次内部来源。
// 参数说明: 无。
// 返回：固定类型标识。
func (b FileBatch) LogValue() slog.Value {
	return slog.StringValue(b.String())
}

// String 业务作用：阻止默认格式化展开加载器冻结的来源计划。
// 参数说明: 无。
// 返回：固定类型标识，不暴露目录或文件路径。
func (l *FileBatchLoader) String() string {
	return "naml.FileBatchLoader{}"
}

// GoString 业务作用：使详细格式化保持加载权限和来源计划脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (l *FileBatchLoader) GoString() string {
	return l.String()
}

// LogValue 业务作用：避免结构化日志递归展开加载器内部计划。
// 参数说明: 无。
// 返回：固定类型标识。
func (l *FileBatchLoader) LogValue() slog.Value {
	return slog.StringValue(l.String())
}
