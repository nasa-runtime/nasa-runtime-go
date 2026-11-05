package nalog

import (
	"log/slog"
	"os"
)

// For 业务作用：为组件创建统一 nalog 入口，提供稳定来源字段与共享输出配置。
// 参数说明：
// - component：静态组件或模块名，最多 256 字节，允许字母、数字和命名分隔符。
// 返回：可并发使用、保留真实调用行号的 logger；非法名称在构造时 panic，不创建文件资源。
func For(component string) *slog.Logger {
	if !validTarget(component) {
		panic("invalid log component name")
	}
	return slog.New(&patternHandler{
		consoleColor: isTerminal(os.Stdout),
		loggerName:   component,
	}).With("component", component)
}
