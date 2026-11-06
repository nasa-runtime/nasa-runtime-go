package naml

import "log/slog"

// Digest 业务作用：向有权调用者显式提供值身份供内部比较，不将摘要输出到默认诊断。
// 参数说明: 无。
// 返回：SHA-256 数组副本；nil 接收者为零数组，摘要不具备认证意义，也不应公开作为秘密指纹。
func (v *ValueFingerprint) Digest() [32]byte {
	if v == nil {
		return [32]byte{}
	}
	return v.digest
}

// Report 业务作用：提供实际编码与排序成本，供宿主核对输出容量。
// 参数说明: 无。
// 返回：独立规模计数；nil 接收者为零报告，排序成本可能受输入 map 的枚举顺序影响。
func (v *ValueFingerprint) Report() FingerprintReport {
	if v == nil {
		return FingerprintReport{}
	}
	return v.report
}

// String 业务作用：阻止默认格式化展开编码预算。
// 参数说明: 无。
// 返回：固定类型标识。
func (f *Fingerprinter) String() string {
	return "naml.Fingerprinter{}"
}

// GoString 业务作用：使详细格式化保持编码预算脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (f *Fingerprinter) GoString() string {
	return f.String()
}

// LogValue 业务作用：阻止结构化日志反射编码预算。
// 参数说明: 无。
// 返回：固定类型标识。
func (f *Fingerprinter) LogValue() slog.Value {
	return slog.StringValue(f.String())
}

// String 业务作用：阻止默认格式化展开原值摘要。
// 参数说明: 无。
// 返回：固定类型标识。
func (v ValueFingerprint) String() string {
	return "naml.ValueFingerprint{}"
}

// GoString 业务作用：使详细格式化保持原值摘要脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (v ValueFingerprint) GoString() string {
	return v.String()
}

// LogValue 业务作用：阻止结构化日志反射原值摘要。
// 参数说明: 无。
// 返回：固定类型标识。
func (v ValueFingerprint) LogValue() slog.Value {
	return slog.StringValue(v.String())
}
