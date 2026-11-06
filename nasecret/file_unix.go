//go:build darwin || linux || freebsd || netbsd || openbsd || dragonfly

package nasecret

import (
	"os"
	"syscall"
)

const secretFileSupported = true

// openSecretFile 业务作用：在固定根权限内打开只读文件，避免FIFO等待写入者而占用加载责任。
// 参数说明：
// - root：宿主借出的已初始化目录能力。
// - path：已经校验并冻结的规范相对路径。
// 返回：真实文件句柄或底层错误，调用者必须复核普通文件类型并负责关闭。
func openSecretFile(root *os.Root, path string) (*os.File, error) {
	return root.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
}
