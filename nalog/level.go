package nalog

import (
	"log/slog"
	"strings"
)

// Level 是日志级别（对照 Rust tracing::Level / Java logback level）。
// Go slog 原生只有 Debug/Info/Warn/Error；为复刻 Rust 的 TRACE，
// 用 slog 的自定义 Level 值（slog.Level 是 int，Debug=-4，可向下扩展）。
type Level int

const (
	// LevelTrace 最细粒度（对照 Rust TRACE）。slog 无 TRACE，用比 Debug 更低的值表示。
	LevelTrace Level = Level(slog.LevelDebug) - 4 // -8
	// LevelDebug 调试。
	LevelDebug Level = Level(slog.LevelDebug) // -4
	// LevelInfo 信息（默认）。
	LevelInfo Level = Level(slog.LevelInfo) // 0
	// LevelWarn 警告。
	LevelWarn Level = Level(slog.LevelWarn) // 4
	// LevelError 错误。
	LevelError Level = Level(slog.LevelError) // 8
)

// String 返回级别的大写名（对照 Rust Level 的 Display：ERROR/WARN/INFO/DEBUG/TRACE）。
// %level / %-5level 渲染时用，故必须是大写、与 Rust 一致。
func (l Level) String() string {
	switch {
	case l <= LevelTrace:
		return "TRACE"
	case l <= LevelDebug:
		return "DEBUG"
	case l <= LevelInfo:
		return "INFO"
	case l <= LevelWarn:
		return "WARN"
	default:
		return "ERROR"
	}
}

// slogLevel 转成 slog.Level（供 handler 比较用）。
func (l Level) slogLevel() slog.Level {
	return slog.Level(l)
}

// parseLevel 把级别字符串解析成 Level。
//
// 与 Rust 的 EnvFilter（支持 "info,my_app=debug" 这种 per-target 过滤）相比，这里做了收敛：
// Go slog 的全局 LevelVar 只表达单一阈值级别，所以只取表达式里的**第一个全局级别 token**
// （逗号前、不含 '=' 的部分），per-target override 不支持（Go slog 无等价机制，这是与 Rust 的
// 天然差异）。无法识别的级别返回 (LevelInfo, false)。
func parseLevel(s string) (Level, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return LevelInfo, false
	}
	// 取第一个逗号前的段；若该段含 '='（per-target），跳过它找下一个全局段。
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" || strings.Contains(part, "=") {
			continue
		}
		switch strings.ToLower(part) {
		case "trace":
			return LevelTrace, true
		case "debug":
			return LevelDebug, true
		case "info":
			return LevelInfo, true
		case "warn", "warning":
			return LevelWarn, true
		case "error":
			return LevelError, true
		case "off", "none":
			// logback OFF：用一个高于 ERROR 的阈值屏蔽一切。
			return LevelError + 4, true
		default:
			return LevelInfo, false
		}
	}
	return LevelInfo, false
}
