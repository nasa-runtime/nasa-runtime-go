package naml

import "log/slog"

// Digest 业务作用：向有权调用者显式提供文件观察身份供内部比较，不将摘要输出到默认诊断。
// 参数说明: 无。
// 返回：SHA-256 数组副本；nil 接收者为零数组，摘要不具备认证意义，也不应公开作为秘密指纹。
func (v *SourceFingerprint) Digest() [32]byte {
	if v == nil {
		return [32]byte{}
	}
	return v.digest
}

// Report 业务作用：提供实际文件观察编码成本，供宿主核对输出容量。
// 参数说明: 无。
// 返回：独立字节和条目计数；nil 接收者为零报告，不表示当前来源仍有效。
func (v *SourceFingerprint) Report() ObservationReport {
	if v == nil {
		return ObservationReport{}
	}
	return v.report
}

// String 业务作用：阻止默认格式化展开编码预算。
// 参数说明: 无。
// 返回：固定类型标识。
func (f *SourceFingerprinter) String() string {
	return "naml.SourceFingerprinter{}"
}

// GoString 业务作用：使详细格式化保持编码预算脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (f *SourceFingerprinter) GoString() string {
	return f.String()
}

// LogValue 业务作用：阻止结构化日志反射编码预算。
// 参数说明: 无。
// 返回：固定类型标识。
func (f *SourceFingerprinter) LogValue() slog.Value {
	return slog.StringValue(f.String())
}

// String 业务作用：阻止默认格式化展开来源观察摘要。
// 参数说明: 无。
// 返回：固定类型标识。
func (v SourceFingerprint) String() string {
	return "naml.SourceFingerprint{}"
}

// GoString 业务作用：使详细格式化保持来源观察摘要脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (v SourceFingerprint) GoString() string {
	return v.String()
}

// LogValue 业务作用：阻止结构化日志反射来源观察摘要。
// 参数说明: 无。
// 返回：固定类型标识。
func (v SourceFingerprint) LogValue() slog.Value {
	return slog.StringValue(v.String())
}
