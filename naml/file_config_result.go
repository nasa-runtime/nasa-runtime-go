package naml

import "log/slog"

// Imports 业务作用：显式提供与当前引导证据绑定的不可变声明计划。
// 参数说明: 无。
// 返回：完整计划；nil 接收者返回 nil，不授予访问权或允许调用方替换准备结果的计划。
func (p *PreparedFileConfig) Imports() *ImportPlan {
	if p == nil {
		return nil
	}
	return p.imports
}

// Resolution 业务作用：提供已经完整求值的私有候选供宿主类型绑定和业务校验。
// 参数说明: 无。
// 返回：不可变求值结果，树与依赖需通过其显式复制入口取得；nil 接收者返回 nil。
func (c *FileConfig) Resolution() *Resolution {
	if c == nil {
		return nil
	}
	return c.resolution
}

// Document 业务作用：提供环境覆盖与表达式求值之前的合并文档，解释原始来源及覆盖历史。
// 参数说明: 无。
// 返回：不可变文档，其树不是最终配置值；nil 或未初始化接收者返回 nil。
func (c *FileConfig) Document() *MergedDocument {
	if c == nil || c.files == nil {
		return nil
	}
	return c.files.Document()
}

// Sources 业务作用：把实际来源序号关联回主文件/profile基线或导入组中的位置。
// 参数说明: 无。
// 返回：独立位置切片；基线 ImportIndex/MatchIndex 为-1，来源名称通过 Document 显式取得。
func (c *FileConfig) Sources() []FileImportSource {
	if c == nil || c.files == nil {
		return nil
	}
	return c.files.Sources()
}

// EnvironmentOrigins 业务作用：解释最终环境覆盖字段的确切来源，避免与文件覆盖历史混淆。
// 参数说明: 无。
// 返回：字段到原始环境名的独立映射，材料可能敏感；nil 接收者返回 nil。
func (c *FileConfig) EnvironmentOrigins() map[string]string {
	if c == nil {
		return nil
	}
	result := make(map[string]string, len(c.environment))
	for name, source := range c.environment {
		result[name] = source
	}
	return result
}

// String 业务作用：阻止默认格式化泄漏引导权限、主文件或环境配置。
// 参数说明: 无。
// 返回：固定类型标识。
func (l *FileConfigLoader) String() string {
	return "naml.FileConfigLoader{}"
}

// GoString 业务作用：使详细格式化保持加载策略脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (l *FileConfigLoader) GoString() string {
	return l.String()
}

// LogValue 业务作用：阻止结构化日志反射完整配置加载策略。
// 参数说明: 无。
// 返回：固定类型标识。
func (l *FileConfigLoader) LogValue() slog.Value {
	return slog.StringValue(l.String())
}

// String 业务作用：避免默认格式化展开引导树、导入声明或原始文件证据。
// 参数说明: 无。
// 返回：固定类型标识。
func (p PreparedFileConfig) String() string {
	return "naml.PreparedFileConfig{}"
}

// GoString 业务作用：使详细格式化保持准备材料脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (p PreparedFileConfig) GoString() string {
	return p.String()
}

// LogValue 业务作用：避免结构化日志递归展开私有引导材料。
// 参数说明: 无。
// 返回：固定类型标识。
func (p PreparedFileConfig) LogValue() slog.Value {
	return slog.StringValue(p.String())
}

// String 业务作用：阻止默认格式化泄漏完整配置值或环境来源。
// 参数说明: 无。
// 返回：固定类型标识。
func (c FileConfig) String() string {
	return "naml.FileConfig{}"
}

// GoString 业务作用：使详细格式化保持完整候选材料脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (c FileConfig) GoString() string {
	return c.String()
}

// LogValue 业务作用：避免结构化日志反射配置树、依赖和文件证据。
// 参数说明: 无。
// 返回：固定类型标识。
func (c FileConfig) LogValue() slog.Value {
	return slog.StringValue(c.String())
}

// Fingerprint 业务作用：提供最终配置值的有界编码身份，不与来源身份或实际应用状态混用。
// 参数说明: 无。
// 返回：完整值指纹，nil 或未初始化候选为 nil；摘要仅供受控比较，不是签名或公开秘密指纹。
func (c *FileConfig) Fingerprint() *ValueFingerprint {
	if c == nil {
		return nil
	}
	return c.fingerprint
}

// SourceFingerprint 业务作用：提供本地文件观察身份，与最终值身份分开进行受控比较。
// 参数说明: 无。
// 返回：完整来源观察摘要；nil 或未初始化候选为 nil，不代表来源现在仍有效或应用允许采用新来源。
func (c *FileConfig) SourceFingerprint() *SourceFingerprint {
	if c == nil {
		return nil
	}
	return c.observation
}

// WatchPlan 业务作用：提供与当前候选同次取得的完整文件和目录观察需求。
// 参数说明: 无。
// 返回：不可变观察计划；nil 或未初始化候选为 nil，不代表监听已安装、来源仍有效或应用允许重载。
func (c *FileConfig) WatchPlan() *WatchPlan {
	if c == nil {
		return nil
	}
	return c.watch
}
