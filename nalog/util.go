package nalog

import (
	"os"
	"runtime"
	"strings"
)

// runtimeCaller 业务作用：从事件调用点取得真实 Go 包名和行号，避免把属性分组伪装成来源。
// 参数说明：
// - pc：slog.Record 保留的调用点程序计数器。
// 返回：包级 target 和源码行号；未知来源保持空值，不生成不可靠的 goroutine 标识。
func runtimeCaller(pc uintptr) (string, int) {
	frames := runtime.CallersFrames([]uintptr{pc})
	frame, _ := frames.Next()
	name := frame.Function
	start := strings.LastIndexByte(name, '/') + 1
	if index := strings.IndexByte(name[start:], '.'); index >= 0 {
		name = name[:start+index]
	}
	return name, frame.Line
}

// runtimeCallerLine 业务作用：取得日志事件的源码行号。
// 参数说明：
// - pc：事件保留的调用点程序计数器。
// 返回：真实源码行号，未知位置为零。
func runtimeCallerLine(pc uintptr) int {
	_, line := runtimeCaller(pc)
	return line
}

// isTerminal 业务作用：按真实终端能力决定控制台颜色，避免把字符设备误认为交互终端。
// 参数说明：
// - f：控制台输出句柄，nil 或已关闭时不启用颜色。
// 返回：系统终端查询成功时为 true，管道、普通文件和不可识别设备为 false。
func isTerminal(f *os.File) bool {
	if f == nil {
		return false
	}
	return terminalDescriptor(f.Fd())
}
