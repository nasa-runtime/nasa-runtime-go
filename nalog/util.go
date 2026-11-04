package nalog

import (
	"os"
	"runtime"
)

// runtimeCallerLine 从 slog.Record 的 PC 解析出源码行号（对照 Rust event.metadata().line()）。
// slog 在 record 里存了调用点的 PC；用 runtime.CallersFrames 还原行号。
func runtimeCallerLine(pc uintptr) int {
	fs := runtime.CallersFrames([]uintptr{pc})
	f, _ := fs.Next()
	return f.Line
}

// isTerminal 判断文件是否为 TTY（控制台是否上色用，对照 Rust std::io::stdout().is_terminal()）。
// 标准库无直接 API；用 Stat 的 ModeCharDevice 近似（字符设备=终端，重定向到普通文件/管道则否）。
func isTerminal(f *os.File) bool {
	info, err := f.Stat()
	if err != nil {
		return false
	}
	return info.Mode()&os.ModeCharDevice != 0
}
