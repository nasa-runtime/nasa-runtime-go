package nalog

import (
	"log/slog"
	"strconv"
	"strings"
)

// Level 使用 slog 的数值顺序表达五级事件及过滤关闭状态。
type Level int

const (
	// LevelOff 仅用于过滤规则，不作为普通事件级别。
	LevelOff Level = 1<<(strconv.IntSize-1) - 1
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

// String 业务作用：将事件级别转换为统一的文本名称。
// 参数说明: 无。
// 返回：五级大写名称或 OFF；其它数值按相邻事件级别归类。
func (l Level) String() string {
	switch {
	case l == LevelOff:
		return "OFF"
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

// slogLevel 业务作用：在过滤裁决中使用标准 slog 数值。
// 参数说明: 无。
// 返回：同一数值的 slog.Level，不改变过滤含义。
func (l Level) slogLevel() slog.Level {
	return slog.Level(l)
}

// parseSeverity 业务作用：识别与 Rust 级别合同一致的名称和零至五数字。
// 参数说明：
// - value：单个级别，不含目标或逗号。
// 返回：过滤阈值及合法标记；不把未知级别忽略或回退为 INFO。
func parseSeverity(value string) (Level, bool) {
	switch strings.ToLower(value) {
	case "trace", "5":
		return LevelTrace, true
	case "debug", "4":
		return LevelDebug, true
	case "info", "3":
		return LevelInfo, true
	case "warn", "2":
		return LevelWarn, true
	case "error", "1":
		return LevelError, true
	case "off", "0":
		return LevelOff, true
	default:
		return LevelInfo, false
	}
}
