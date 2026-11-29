package nametrics_core

import "golang.org/x/sys/unix"

const (
	resourcePeakRSSUnit = 1
	resourceFDDirectory = "/dev/fd"
)

// resourceProcessIO 业务作用：显式保留 Darwin 不提供同义进程 I/O 计数的来源状态。
// 参数说明: 无。
// 返回：不支持状态，不用其它口径替代累计量。
func resourceProcessIO(_ int) ([]Sample, string) {
	return nil, "unsupported"
}

// resourceFilesystemBlockSize 业务作用：选择 Darwin 文件系统容量计数的实际块单位。
// 参数说明：
// - info：当前挂载系统统计。
// 返回：每个分配块的字节数。
func resourceFilesystemBlockSize(info unix.Statfs_t) float64 {
	return float64(info.Bsize)
}
