//go:build !linux && !darwin

package nametrics_core

// resourceProcessUsage 业务作用：在缺少当前进程原生接口时显式报告平台状态。
// 参数说明: 无。
// 返回：不支持状态，无替代计数。
func resourceProcessUsage() ([]Sample, string) {
	return nil, "unsupported"
}

// resourceProcessMemory 业务作用：在当前平台没有进程内存接口时撤销原采样资格。
// 参数说明: 无。
// 返回：不支持状态，无替代值。
func resourceProcessMemory(_ int) ([]Sample, string) {
	return nil, "unsupported"
}

// resourceProcessFDs 业务作用：在缺少当前平台描述符接口时保持状态可解释。
// 参数说明: 无。
// 返回：不支持状态，不猜测打开数量。
func resourceProcessFDs(_ int) ([]Sample, string) {
	return nil, "unsupported"
}

// resourceProcessIO 业务作用：在缺少平台存储统计时避免输出无同义口径的进程累计数。
// 参数说明: 无。
// 返回：不支持状态，无替代值。
func resourceProcessIO(_ int) ([]Sample, string) {
	return nil, "unsupported"
}

// resourceFilesystem 业务作用：在没有实际挂载接口的构建中明确来源不可采集。
// 参数说明: 无。
// 返回：不支持状态，不用路径存在性推导容量。
func resourceFilesystem(_, _ string, _ resourceMounts) ([]Sample, string) {
	return nil, "unsupported"
}
