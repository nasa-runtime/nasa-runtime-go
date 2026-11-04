package date

import "time"

// 加减 / 截断 / 区间 / 当下：均以 int64 epoch 毫秒为输入输出。

// ==================== 溢出检查的整数运算 ====================

// checkedMul 做带溢出检测的乘法（替代 Rust 的 checked_mul）。Go 没有内建 checked 算术，须手写。
func checkedMul(a, b int64) (int64, bool) {
	if a == 0 || b == 0 {
		return 0, true
	}
	p := a * b
	// 反除校验是否溢出；并单独处理 MinInt64 / -1 这个会 panic/溢出的特例。
	if (a == -1 && b == minInt64) || (b == -1 && a == minInt64) || p/b != a {
		return 0, false
	}
	return p, true
}

// checkedAdd 做带溢出检测的加法（替代 Rust 的 checked_add）。
func checkedAdd(a, b int64) (int64, bool) {
	s := a + b
	// 同号相加结果却变号 → 溢出。
	if (a > 0 && b > 0 && s < 0) || (a < 0 && b < 0 && s > 0) {
		return 0, false
	}
	return s, true
}

const (
	minInt64 = -1 << 63
	maxInt64 = 1<<63 - 1
)

// addScaled = ms + n*factor，全程溢出检查（对照 Rust add_scaled）。
func addScaled(ms, n, factor int64) (int64, error) {
	d, ok := checkedMul(n, factor)
	if !ok {
		return 0, ErrOverflow
	}
	r, ok := checkedAdd(ms, d)
	if !ok {
		return 0, ErrOverflow
	}
	return r, nil
}

// AddMillis 加毫秒（可负）。
func AddMillis(ms, n int64) (int64, error) { return addScaled(ms, n, 1) }

// AddSeconds 加秒（可负）。
func AddSeconds(ms, n int64) (int64, error) { return addScaled(ms, n, 1000) }

// AddMinutes 加分钟（可负）。
func AddMinutes(ms, n int64) (int64, error) { return addScaled(ms, n, 60*1000) }

// AddHours 加小时（可负）。
func AddHours(ms, n int64) (int64, error) { return addScaled(ms, n, 60*60*1000) }

// AddDays 加天（可负）。
func AddDays(ms, n int64) (int64, error) { return addScaled(ms, n, DayMs) }

// AddWeeks 加周（可负）。
func AddWeeks(ms, n int64) (int64, error) { return addScaled(ms, n, 7*DayMs) }

// AddMonths 加月（可负），按 GMT+8 日历，月末收缩（如 1/31 + 1 月 = 2/28）。
//
// 【关键：必须手动收缩，不能用 time.AddDate】
// Go 的 t.AddDate(0,1,0) 是“规范化”而非“收缩”：Jan 31 + 1 月 → Mar 3（因为 Feb 没有 31 日，向后溢出）。
// 而 Java Calendar / Rust chrono 是“收缩”：Jan 31 + 1 月 → Feb 28。为对齐 Java/Rust 语义，
// 这里手动计算目标年月，再把日截断到目标月的最后一天，保留原时分秒。
func AddMonths(ms int64, n int32) (int64, error) {
	loc := Gmt8()
	t := time.UnixMilli(ms).In(loc)
	y, m, d := t.Date()
	hh, mm, ss := t.Clock()
	ns := t.Nanosecond()

	// 用 0-based 月序做带符号的整除/取模，正确处理负数与跨年。
	total := (int(m) - 1) + int(n)
	ty := y + floorDiv(total, 12)
	tm := floorMod(total, 12) + 1 // 回到 1-based

	// 目标年越出 chrono NaiveDate 可表示域 → 返回 Overflow（对齐 Rust checked_add_months 超域返 None→Err）。
	// 否则 time.Date 会对极端年份静默规范化、UnixMilli 做 int64 乘法静默回绕成错误 ms 且 err==nil，
	// 把垃圾时间戳当合法值返回（唯一"Go 返错值不报错 vs Rust 报错"的语义倒退，此处补齐）。
	if ty < chronoMinYear || ty > chronoMaxYear {
		return 0, ErrOverflow
	}

	// 把日收缩到目标月最后一天（月末收缩的核心）。
	if maxD := daysInMonth(ty, tm, loc); d > maxD {
		d = maxD
	}
	return time.Date(ty, time.Month(tm), d, hh, mm, ss, ns, loc).UnixMilli(), nil
}

// AddYears 加年（可负），= 加 n×12 月（2/29 + 1 年 = 2/28），按 GMT+8 日历。
func AddYears(ms int64, n int32) (int64, error) {
	months := int64(n) * 12
	if months < minInt32 || months > maxInt32 {
		return 0, ErrOverflow
	}
	return AddMonths(ms, int32(months))
}

const (
	minInt32 = -1 << 31
	maxInt32 = 1<<31 - 1
	// chrono NaiveDate 可表示年份域（对齐 Rust chrono：超出即 Overflow）。
	chronoMinYear = -262144
	chronoMaxYear = 262143
)

// floorDiv 向下取整除法（处理负数：-1/12 = -1 而非 0）。
func floorDiv(a, b int) int {
	q := a / b
	if (a%b != 0) && ((a < 0) != (b < 0)) {
		q--
	}
	return q
}

// floorMod 向下取整取模（结果与除数同号，始终 [0,12)）。
func floorMod(a, b int) int {
	m := a % b
	if m != 0 && ((m < 0) != (b < 0)) {
		m += b
	}
	return m
}

// daysInMonth 返回某年某月（1-based）的天数。
// 技巧：下个月的“第 0 天” = 本月最后一天，其 Day() 即天数。
func daysInMonth(year, month int, loc *time.Location) int {
	return time.Date(year, time.Month(month)+1, 0, 0, 0, 0, 0, loc).Day()
}

// ==================== 步长单位（用于 AllTime）====================

// Unit 是时间步长单位。
type Unit int

const (
	UnitMillis Unit = iota
	UnitSeconds
	UnitMinutes
	UnitHours
	UnitDays
	UnitWeeks
	UnitMonths
	UnitYears
)

// step 把 ms 按 unit 步进 n（对照 Rust step）。月/年单位需把 n 收窄到 int32，越界报溢出。
func step(ms int64, unit Unit, n int64) (int64, error) {
	switch unit {
	case UnitMillis:
		return AddMillis(ms, n)
	case UnitSeconds:
		return AddSeconds(ms, n)
	case UnitMinutes:
		return AddMinutes(ms, n)
	case UnitHours:
		return AddHours(ms, n)
	case UnitDays:
		return AddDays(ms, n)
	case UnitWeeks:
		return AddWeeks(ms, n)
	case UnitMonths:
		if n < minInt32 || n > maxInt32 {
			return 0, ErrOverflow
		}
		return AddMonths(ms, int32(n))
	case UnitYears:
		if n < minInt32 || n > maxInt32 {
			return 0, ErrOverflow
		}
		return AddYears(ms, int32(n))
	default:
		return 0, ErrOverflow
	}
}

// ==================== 截断 / 区间 ====================

// Earliest 取 ms 在指定 Java pattern 精度下的最早时刻（GMT+8）。
// = Parse(Format(ms,pat),pat)：格式化丢弃低于精度的位，再解析回。例：Earliest(t,"yyyy-MM-dd") → 当天 00:00:00。
func Earliest(ms int64, javaPattern string) (int64, error) {
	s, err := Format(ms, javaPattern)
	if err != nil {
		return 0, err
	}
	return Parse(s, javaPattern)
}

// AllTime 返回 [start,end) 内、按 precisionPattern 精度对齐、以 unit 步进的所有时刻，用 returnPattern 格式化。
// 对照 Rust all_time。start > end 返回空。注意循环结构与 Rust 一致：先 push 再 step，cur>=end 才 break。
func AllTime(start, end int64, precisionPattern, returnPattern string, unit Unit) ([]string, error) {
	out := []string{}
	if start > end {
		return out, nil
	}
	cur, err := Earliest(start, precisionPattern)
	if err != nil {
		return nil, err
	}
	for {
		s, err := Format(cur, returnPattern)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
		cur, err = step(cur, unit, 1)
		if err != nil {
			return nil, err
		}
		if cur >= end {
			break
		}
	}
	return out, nil
}

// AllDays 返回 [start,end) 内逐日的字符串（按 yyyy-MM-dd 精度对齐，步进 1 天）。
func AllDays(start, end int64, returnPattern string) ([]string, error) {
	return AllTime(start, end, FYMD, returnPattern, UnitDays)
}

// AllMonths 返回 [start,end) 内逐月的字符串（按 yyyyMM 精度对齐，步进 1 月）。
func AllMonths(start, end int64, returnPattern string) ([]string, error) {
	return AllTime(start, end, FYm, returnPattern, UnitMonths)
}

// ==================== 当下 ====================

// Now 当前时刻按默认格式 yyyy-MM-dd HH:mm:ss（GMT+8）。
func Now() (string, error) { return Format(NowMs(), FYMDHMS) }

// Today 今天（yyyy-MM-dd，GMT+8）。
func Today() (string, error) { return Format(NowMs(), FYMD) }

// TodayFmt 今天按指定 pattern（GMT+8）。
func TodayFmt(javaPattern string) (string, error) { return Format(NowMs(), javaPattern) }

// Yesterday 昨天（yyyy-MM-dd，GMT+8）。
func Yesterday() (string, error) {
	ms, err := AddDays(NowMs(), -1)
	if err != nil {
		return "", err
	}
	return Format(ms, FYMD)
}

// YesterdayFmt 昨天按指定 pattern（GMT+8）。
func YesterdayFmt(javaPattern string) (string, error) {
	ms, err := AddDays(NowMs(), -1)
	if err != nil {
		return "", err
	}
	return Format(ms, javaPattern)
}
