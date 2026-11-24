//go:build unix

package nadisc_kubernetes

import (
	"os"
	"syscall"
)

// openCredentialFile 业务作用：以非阻塞只读方式打开认证文件，避免路径轮换到 FIFO 后滞留。
// 参数说明：
// - path：从唯一认证来源选中的位置。
// 返回：由调用者检查类型并关闭的实际句柄，打开失败返回底层错误。
func openCredentialFile(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
}
