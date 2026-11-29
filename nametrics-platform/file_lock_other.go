//go:build !linux && !darwin

package nametrics_platform

import "os"

// lockPlatformFile 业务作用：当前环境缺少受支持的本地文件排他实现时拒绝取得写权。
// 参数说明: 无。
// 返回：不支持。控制器只有真实 owner 才能提交平台动作。
func lockPlatformFile(_ string) (*os.File, error) {
	return nil, ErrUnsupported
}

// openPlatformFileRead 业务作用：缺少受支持的授权文件打开方式时拒绝平台读写。
// 参数说明: 无。
// 返回：不支持，不取得既有文件。
func openPlatformFileRead(_ string) (*os.File, error) {
	return nil, ErrUnsupported
}
