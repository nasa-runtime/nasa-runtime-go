// Package date 提供日期格式、时区与日历计算，属于 nabase 的基础工具。
// 兼容格式与时区规则由具体 API 决定，日历日期计算不能用固定毫秒数替代。
package date

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// ==================== 常量（对照 Java DateUtils）====================

const (
	// DayS 一天的秒数。
	DayS int64 = 24 * 60 * 60
	// DayMs 一天的毫秒数。
	DayMs int64 = DayS * 1000
	// Gmt8OffsetSecs GMT+8 偏移秒数（北京/上海）。
	Gmt8OffsetSecs = 8 * 3600
)

// 一组预置 Java pattern 常量（与 Rust 同名对齐）。
const (
	FYM         = "yyyy-MM"             // 年-月
	FYMD        = "yyyy-MM-dd"          // 年-月-日
	FYMDHMS     = "yyyy-MM-dd HH:mm:ss" // 默认格式：年-月-日 时:分:秒
	FYm         = "yyyyMM"              // 紧凑年月
	FYmd        = "yyyyMMdd"            // 紧凑年月日
	FYmdhms     = "yyyyMMddHHmmss"      // 紧凑到秒
	FYMPath     = "yyyy/MM"             // 路径风格年月
	FYMDPath    = "yyyy/MM/dd"          // 路径风格年月日
	FYMDHMSPath = "yyyy/MM/dd HH:mm:ss" // 路径风格到秒
)

// autoFormats 是 GetFormat 自动识别用的（Java pattern → 锚定正则）表，顺序敏感（长格式在前）。
// 对照 Rust AUTO_FORMATS / Java DateUtils.formats。
var autoFormats = []struct{ pat, re string }{
	{FYMDHMS, `^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$`},
	{FYMD, `^\d{4}-\d{2}-\d{2}$`},
	{FYM, `^\d{4}-\d{2}$`},
	{FYm, `^\d{6}$`},
	{FYmd, `^\d{8}$`},
	{FYmdhms, `^\d{14}$`},
	{"yyyyMMddHH", `^\d{10}$`},
	{"yyyyMMddHHmm", `^\d{12}$`},
	{FYMDHMSPath, `^\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2}$`},
	{FYMDPath, `^\d{4}/\d{2}/\d{2}$`},
	{FYMPath, `^\d{4}/\d{2}$`},
	{"yyyy", `^\d{4}$`},
	{"HH:mm:ss", `^\d{2}:\d{2}:\d{2}$`},
	{"yyyy-MM-dd HH:mm", `^\d{4}-\d{2}-\d{2} \d{2}:\d{2}$`},
	{"yyyy-MM-dd HH", `^\d{4}-\d{2}-\d{2} \d{2}$`},
}

// ==================== 错误 ====================

var (
	// ErrOverflow 时间戳越界 / 加减溢出。
	ErrOverflow = errors.New("timestamp overflow / out of range")
	// ErrOffset 非法时区偏移。
	ErrOffset = errors.New("invalid timezone offset")
)

// ParseError 表示解析失败（输入与 pattern 不匹配）。
type ParseError struct{ Msg string }

func (e *ParseError) Error() string { return "date parse error: " + e.Msg }

// UnknownFormatError 表示无法识别的日期格式（GetFormat/ParseAuto）。
type UnknownFormatError struct{ Input string }

func (e *UnknownFormatError) Error() string {
	return fmt.Sprintf("unknown date format: %q", e.Input)
}

// ==================== 时区 / 当前时刻 ====================

// Gmt8 返回 GMT+8 固定偏移时区（默认时区）。
func Gmt8() *time.Location {
	return time.FixedZone("GMT+8", Gmt8OffsetSecs)
}

// OffsetHours 构造东 hours 时区偏移（如 OffsetHours(8)=GMT+8；负数为西区）。
func OffsetHours(hours int) (*time.Location, error) {
	// 校验偏移在 ±24h 内，超出视为非法（对照 Rust FixedOffset::east_opt 的 None）。
	if hours < -24 || hours > 24 {
		return nil, ErrOffset
	}
	return time.FixedZone(fmt.Sprintf("GMT%+d", hours), hours*3600), nil
}

// NowMs 返回当前 epoch 毫秒。
func NowMs() int64 {
	return time.Now().UnixMilli()
}

// ==================== Java pattern → Go 参考布局 ====================

// javaToGo 把 Java SimpleDateFormat pattern 转成 Go 的参考时间布局。
//
// 映射：yyyy→2006、yy→06、MM→01、dd→02、HH→15、mm→04、ss→05、SSS→000；
// 单引号内为字面量；其余字符（- / : . 空格 等）原样作字面量。
//
// 【关于 SSS（毫秒）的限制】Go 只在毫秒前带 '.' 或 ',' 时才识别小数秒（".000"）。
// 所以 "ss.SSS" → "05.000" 正确（Go 把 .000 当 3 位小数秒）；但裸 "ssSSS"（无分隔点）
// Go 无法表达内联毫秒，会把 "000" 当字面量——这与 chrono 的 %3f 行为不同。预置 pattern 都不含裸 SSS，可接受。
type layoutInfo struct {
	goLayout        string
	augmentedLayout string
	defaultSuffix   string
}

var (
	layoutCache   = make(map[string]layoutInfo)
	layoutCacheMu sync.RWMutex
)

func getLayoutInfo(pat string) layoutInfo {
	layoutCacheMu.RLock()
	if info, ok := layoutCache[pat]; ok {
		layoutCacheMu.RUnlock()
		return info
	}
	layoutCacheMu.RUnlock()

	layoutCacheMu.Lock()
	defer layoutCacheMu.Unlock()
	if info, ok := layoutCache[pat]; ok {
		return info
	}

	goLayout := javaToGo(pat)

	defaults := []struct{ token, def string }{
		{"2006", "1970"},
		{"01", "01"},
		{"02", "01"},
		{"15", "00"},
		{"04", "00"},
		{"05", "00"},
	}
	augmentedLayout := goLayout
	var defaultSuffix string
	for _, d := range defaults {
		if !strings.Contains(goLayout, d.token) {
			augmentedLayout += " " + d.token
			defaultSuffix += " " + d.def
		}
	}

	info := layoutInfo{
		goLayout:        goLayout,
		augmentedLayout: augmentedLayout,
		defaultSuffix:   defaultSuffix,
	}
	layoutCache[pat] = info
	return info
}

// javaToGo 把 Java SimpleDateFormat pattern 转成 Go 的参考时间布局。
//
// 映射：yyyy→2006、yy→06、MM→01、dd→02、HH→15、mm→04、ss→05、SSS→000；
// 单引号内为字面量；其余字符（- / : . 空格 等）原样作字面量。
//
// 【关于 SSS（毫秒）的限制】Go 只在毫秒前带 '.' 或 ',' 时才识别小数秒（".000"）。
// 所以 "ss.SSS" → "05.000" 正确（Go 把 .000 当 3 位小数秒）；但裸 "ssSSS"（无分隔点）
// Go 无法表达内联毫秒，会把 "000" 当字面量——这与 chrono 的 %3f 行为不同。预置 pattern 都不含裸 SSS，可接受。
func javaToGo(pat string) string {
	// 多字符 token 按最长匹配（yyyy 在 yy 前、SSS 单列）。
	type tok struct{ j, g string }
	tokens := []tok{
		{"yyyy", "2006"},
		{"yy", "06"},
		{"SSS", "000"},
		{"MM", "01"},
		{"dd", "02"},
		{"HH", "15"},
		{"mm", "04"},
		{"ss", "05"},
	}
	var out strings.Builder
	i := 0
	for i < len(pat) {
		// 单引号字面量：直到下一个单引号
		if pat[i] == '\'' {
			i++
			for i < len(pat) && pat[i] != '\'' {
				out.WriteByte(pat[i])
				i++
			}
			i++ // 跳过闭合单引号
			continue
		}
		matched := false
		for _, t := range tokens {
			if strings.HasPrefix(pat[i:], t.j) {
				out.WriteString(t.g)
				i += len(t.j)
				matched = true
				break
			}
		}
		if matched {
			continue
		}
		// 普通字面量字符（Go 布局无需转义）
		out.WriteByte(pat[i])
		i++
	}
	return out.String()
}

// ==================== 格式化 ====================

// FormatOffset 用指定时区 + Java pattern 格式化 epoch 毫秒。
func FormatOffset(loc *time.Location, ms int64, javaPattern string) (string, error) {
	// 把 epoch 毫秒还原成指定时区的时刻，再用转换后的 Go 布局格式化。
	t := time.UnixMilli(ms).In(loc)
	info := getLayoutInfo(javaPattern)
	return t.Format(info.goLayout), nil
}

// Format 用 GMT+8 + Java pattern 格式化 epoch 毫秒（对照 Java format(long,f)）。
func Format(ms int64, javaPattern string) (string, error) {
	return FormatOffset(Gmt8(), ms, javaPattern)
}

// FormatDefault 默认格式 yyyy-MM-dd HH:mm:ss（GMT+8）。
func FormatDefault(ms int64) (string, error) { return Format(ms, FYMDHMS) }

// FormatYMD 格式 yyyy-MM-dd（GMT+8）。
func FormatYMD(ms int64) (string, error) { return Format(ms, FYMD) }

// FormatYM 格式 yyyy-MM（GMT+8）。
func FormatYM(ms int64) (string, error) { return Format(ms, FYM) }

// FormatYmd 紧凑格式 yyyyMMdd（GMT+8）。
func FormatYmd(ms int64) (string, error) { return Format(ms, FYmd) }

// FormatYmdhms 紧凑格式 yyyyMMddHHmmss（GMT+8）。
func FormatYmdhms(ms int64) (string, error) { return Format(ms, FYmdhms) }

// FormatYMDPath 路径风格 yyyy/MM/dd（GMT+8）。
func FormatYMDPath(ms int64) (string, error) { return Format(ms, FYMDPath) }

// ==================== 解析 ====================

// ParseOffset 用指定时区 + Java pattern 解析为 epoch 毫秒；缺失字段按默认补（年 1970/月日 01/时分秒 00）。
func ParseOffset(loc *time.Location, input, javaPattern string) (int64, error) {
	info := getLayoutInfo(javaPattern)
	inp := strings.TrimSpace(input)
	if info.defaultSuffix != "" {
		inp += info.defaultSuffix
	}
	t, err := time.ParseInLocation(info.augmentedLayout, inp, loc)
	if err != nil {
		return 0, &ParseError{Msg: fmt.Sprintf("%q 不匹配 %q: %v", input, info.goLayout, err)}
	}
	return t.UnixMilli(), nil
}

// Parse 用 GMT+8 + Java pattern 解析为 epoch 毫秒（对照 Java parseLong(dt,f)）。
func Parse(input, javaPattern string) (int64, error) {
	return ParseOffset(Gmt8(), input, javaPattern)
}

// ParseAuto 自动识别日期字符串格式（GMT+8）解析为 epoch 毫秒（对照 Java parseLong(dt)）。
func ParseAuto(input string) (int64, error) {
	pat, err := GetFormat(input)
	if err != nil {
		return 0, err
	}
	return Parse(input, pat)
}

// GetFormat 识别日期字符串对应的 Java pattern（顺序匹配预置正则，与 Java getFormat 同源）。
func GetFormat(input string) (string, error) {
	s := strings.TrimSpace(input)
	for _, f := range autoFormats {
		if simpleMatch(f.re, s) {
			return f.pat, nil
		}
	}
	return "", &UnknownFormatError{Input: s}
}

// simpleMatch 是极简正则匹配器，只支持本 crate autoFormats 用到的 ^ $ \d{n} 与字面量，避免引入 regexp 依赖。
// 逐字节扫描正则主体（去掉 ^ $ 锚），\d{n} 要求 n 个连续数字，其余按字面量逐字符比对，末尾要求输入恰好耗尽。
// 完全照搬 Rust simple_match 的逻辑以保证识别行为一致。
func simpleMatch(re, s string) bool {
	body := re
	if strings.HasPrefix(body, "^") && strings.HasSuffix(body, "$") {
		body = body[1 : len(body)-1]
	}
	si, ri := 0, 0
	for ri < len(body) {
		if body[ri] == '\\' && ri+1 < len(body) && body[ri+1] == 'd' {
			// 解析 \d{n}
			ri += 2
			n := 0
			if ri < len(body) && body[ri] == '{' {
				ri++
				for ri < len(body) && body[ri] >= '0' && body[ri] <= '9' {
					n = n*10 + int(body[ri]-'0')
					ri++
				}
				if ri < len(body) && body[ri] == '}' {
					ri++
				}
			} else {
				n = 1
			}
			for k := 0; k < n; k++ {
				if si >= len(s) || s[si] < '0' || s[si] > '9' {
					return false
				}
				si++
			}
		} else {
			// 字面量字符
			if si >= len(s) || s[si] != body[ri] {
				return false
			}
			si++
			ri++
		}
	}
	return si == len(s)
}
