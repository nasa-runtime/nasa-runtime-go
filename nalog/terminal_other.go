//go:build !darwin && !dragonfly && !freebsd && !netbsd && !openbsd && !linux && !windows

package nalog

// terminalDescriptor 业务作用：在没有终端能力查询的系统上保持纯文本输出。
// 参数说明：
// - fd：宿主输出描述符，当前平台不对其执行控制操作。
// 返回：false，避免向未知设备写入 ANSI 控制字节。
func terminalDescriptor(fd uintptr) bool {
	return false
}
