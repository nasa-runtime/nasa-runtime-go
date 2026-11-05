//go:build darwin || dragonfly || freebsd || netbsd || openbsd

package nalog

import "golang.org/x/sys/unix"

// terminalDescriptor 业务作用：通过终端控制查询确认 BSD 系统的输出设备能力。
// 参数说明：
// - fd：需要判断的文件描述符。
// 返回：仅真实终端返回 true，查询失败时保持无颜色输出。
func terminalDescriptor(fd uintptr) bool {
	_, err := unix.IoctlGetTermios(int(fd), unix.TIOCGETA)
	return err == nil
}
