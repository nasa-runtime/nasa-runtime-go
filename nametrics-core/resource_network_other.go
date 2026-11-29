//go:build !linux

package nametrics_core

// resourceNetwork 业务作用：在缺少受管命名空间接口时显式保留白名单来源状态。
// 参数说明: 无。
// 返回：平台不支持，无替代数据。
func resourceNetwork(_ int, _, _ string) ([]Sample, string) {
	return nil, "unsupported"
}
