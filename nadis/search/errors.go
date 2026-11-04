package search

import (
	"fmt"
	"strconv"
	"strings"
)

// errors.go —— 本子包自定义本地 error 与 Java 兼容数值/字符串 helper。
//
// 父包 nedis 的 newErr/wrapRedis 未导出，故本子包自带轻量 error 构造（对照 Rust
// NasaRedisError::{Config, Codec} 两类——查询/元数据层主要是 Config，序列化是 Codec）。
// 想被父包 NedisError 的 errors.Is/As 链感知时，调用方可自行包装；本层只产生明确文本。

// SearchError 是 search 子包的本地错误类型。Kind 区分 Config（构建期/参数校验）与
// Codec（序列化/反序列化）与 Redis（命令执行）三类（对照 Rust NasaRedisError 子集）。
type SearchError struct {
	Kind    string // "config" | "codec" | "redis"
	Msg     string
	Wrapped error
}

func (e *SearchError) Error() string {
	if e.Wrapped != nil {
		return fmt.Sprintf("search %s: %s: %v", e.Kind, e.Msg, e.Wrapped)
	}
	return fmt.Sprintf("search %s: %s", e.Kind, e.Msg)
}

func (e *SearchError) Unwrap() error { return e.Wrapped }

// configErr 构造构建期/参数校验错（对照 Rust NasaRedisError::Config）。
func configErr(format string, args ...any) *SearchError {
	return &SearchError{Kind: "config", Msg: fmt.Sprintf(format, args...)}
}

// codecErr 构造编解码错（对照 Rust NasaRedisError::Codec）。
func codecErr(format string, args ...any) *SearchError {
	return &SearchError{Kind: "codec", Msg: fmt.Sprintf(format, args...)}
}

// redisErr 包装底层 redis 命令错（对照 Rust RedisError → NasaRedisError）。
func redisErr(err error, format string, args ...any) *SearchError {
	return &SearchError{Kind: "redis", Msg: fmt.Sprintf(format, args...), Wrapped: err}
}

// ─────────────────────────── Java 兼容 helper ───────────────────────────

// JavaStringHash 逐位复刻 Java String.hashCode()：
// h = s[0]*31^(n-1) + ... + s[n-1]，按 **UTF-16 code unit** 计算（不是字节、不是 rune）。
// wrapping（Go int32 溢出自然回绕）对齐 Java int 溢出语义。权威向量："abc" → 96354。
// 对照 Rust partition::java_string_hash；用于 BUCKET 散列（持久化协议，必须逐位一致）。
func JavaStringHash(s string) int32 {
	var h int32
	// Go range string 解出的是 rune（Unicode 码点）；Java hashCode 用 UTF-16 code unit，
	// 故须把 >0xFFFF 的码点拆成代理对（surrogate pair）逐 unit 计算，与 Java 对齐。
	for _, r := range s {
		if r <= 0xFFFF {
			h = h*31 + int32(uint16(r))
		} else {
			// 拆代理对：high = 0xD800 + ((r-0x10000)>>10)，low = 0xDC00 + ((r-0x10000)&0x3FF)。
			rr := uint32(r) - 0x10000
			high := uint16(0xD800 + (rr >> 10))
			low := uint16(0xDC00 + (rr & 0x3FF))
			h = h*31 + int32(high)
			h = h*31 + int32(low)
		}
	}
	return h
}

// formatFloat 定点最短十进制表示（FT.CREATE WEIGHT / 数值区间 / JSONPath filter 渲染用）。
// 必须用 'f'（定点）而非 'g'：'g' 在指数 <-4 或 >=21 时切科学计数法（如 0.00005→"5e-05"），
// 而 RedisJSON 的 JSONPath filter 数字文法【拒绝】科学计数法 → ARRAY/BUCKET 查询含小数边界
// （手续费率/价格 tick 等 <1e-4 的常见金融值）会被解析报错而非匹配。
// 'f',-1 给定点最短表示，与 Rust 各处 `format!("{v}")`（f64::Display 永不用科学计数法）逐值对齐。
func formatFloat(v float64) string {
	return strconv.FormatFloat(v, 'f', -1, 64)
}

// parseInt64 / parseFloat64 / contains —— 小 helper（避免在多处直接 import strconv/strings）。
func parseInt64(s string) (int64, error)     { return strconv.ParseInt(s, 10, 64) }
func parseFloat64(s string) (float64, error) { return strconv.ParseFloat(s, 64) }
func contains(s, sub string) bool            { return strings.Contains(strings.ToLower(s), sub) }
