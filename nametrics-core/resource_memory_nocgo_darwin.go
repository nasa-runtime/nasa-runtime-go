//go:build !cgo

package nametrics_core

// resourceProcessMemory 业务作用：在没有 Darwin 进程接口的构建中显式撤销内存与线程观测资格。
// 参数说明: 无。
// 返回：不支持状态，不使用 Go 堆大小冒充进程内存。
func resourceProcessMemory(_ int) ([]Sample, string) {
	return nil, "unsupported"
}
