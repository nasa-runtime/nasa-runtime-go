//go:build !darwin && !linux && !freebsd && !netbsd && !openbsd && !dragonfly

package nasecret

import "os"

const secretFileSupported = false

// openSecretFile 业务作用：在未提供受控文件合同的平台明确拒绝，不退化为可能无限等待特殊文件的打开方式。
// 参数说明：
// - root：未被访问的目录能力。
// - path：未被打开的来源路径。
// 返回：固定Unsupported，不创建句柄。
func openSecretFile(root *os.Root, path string) (*os.File, error) {
	return nil, secretError("", Unsupported)
}
