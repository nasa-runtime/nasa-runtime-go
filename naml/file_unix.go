//go:build darwin || linux || freebsd || netbsd || openbsd || dragonfly

package naml

import (
	"os"
	"syscall"
)

const fileAccessSupported = true

// openConfigFile 业务作用：在固定目录能力内打开文件，避免路径变成 FIFO 后等待写入者。
// 参数说明：
// - root：宿主借出的目录能力。
// - path：已校验的根内相对路径。
// 返回：只读句柄或底层错误；调用者必须检查实际文件类型并承担关闭责任。
func openConfigFile(root *os.Root, path string) (*os.File, error) {
	return root.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
}
