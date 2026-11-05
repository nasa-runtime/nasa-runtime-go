package nalog

import "golang.org/x/sys/windows"

// terminalDescriptor 业务作用：确认 Windows 控制台能够处理 ANSI 转义序列。
// 参数说明：
// - fd：需要判断的输出句柄。
// 返回：控制台已启用虚拟终端处理时为 true，不修改宿主控制台模式。
func terminalDescriptor(fd uintptr) bool {
	var mode uint32
	if err := windows.GetConsoleMode(windows.Handle(fd), &mode); err != nil {
		return false
	}
	return mode&windows.ENABLE_VIRTUAL_TERMINAL_PROCESSING != 0
}
