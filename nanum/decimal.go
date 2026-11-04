package nanum

import (
	"math"
	"math/big"
	"math/bits"
	"strconv"
	"strings"
)

// BigDecimal 高精度段（对照 Java Numeric 的 BigDecimal API + Decimal 后缀便捷段）。
//
// 定点 i128 热路径（arithmetic/io）受 MaxScale=8 限；**scale>8 走本模块的 Decimal 退化路径**，不受 8 位上限。
//
// # 为什么自实现 Decimal，而不套 shopspring/decimal
//
//   - shopspring 的除法 DivisionPrecision 默认是“补零截断”（高 scale 除法会在固定有效位后补 0，数学错误），
//     且其 scale 派生量未做 checked，极端 exponent 下会 panic / OOM。
//   - 本组件需要“真任意精度除法”（如 Divide(1,3,120) 得真正 120 位）+ “极端 scale 返 error 不 panic”。
//
// 故自建 Decimal 类型：value = unscaled × 10^(-exponent)，unscaled 为 int128、exponent 为 int64。
// 所有运算自实现 checked int128 算术（roundInt128Div / setScaleRoundChecked / checkedAddBD / checkedMulBD /
// divideScaledExact）。
//
// # 文本表现
//
// String() 用普通十进制（不走 Java 的科学计数法），故与 Java BigDecimal.toString 在负 scale/科学计数法下文本不同，
// 但**数值/scale 等价**。若业务把结果文本直接落库/序列化/比对，需自备 Java 兼容 formatter。

// MaxDecimalExpansion Decimal 运算展开 10^n（scale 对齐）的位数上限，**防天量分配 OOM**。
const MaxDecimalExpansion uint64 = 1_000_000

// Decimal 任意精度十进制：value = unscaled × 10^(-exponent)。
// 对照 Java BigDecimal（unscaledValue + scale）。exponent 即 Java 的 scale。
type Decimal struct {
	unscaled int128
	exponent int64 // = Java scale；value = unscaled × 10^-exponent
}

// newDecimal 内部构造。
func newDecimal(unscaled int128, exponent int64) Decimal {
	return Decimal{unscaled: unscaled, exponent: exponent}
}

// NewDecimalRaw 用 unscaled 与 scale(=exponent) 直接构造 Decimal（对照 Java new BigDecimal(BigInteger,int)）。
// value = unscaled × 10^-scale。
func NewDecimalRaw(unscaled *big.Int, scale int64) Decimal {
	var zero int128
	u, err := zero.FromBigInt(unscaled)
	if err != nil {
		panic(err)
	}
	return newDecimal(u, scale)
}

// Unscaled 返回 unscaled 整数的拷贝。
func (d Decimal) Unscaled() *big.Int {
	return d.unscaled.ToBigInt()
}

// Scale 返回 scale（= exponent，对照 Java BigDecimal.scale()）。
func (d Decimal) Scale() int64 { return d.exponent }

// IsZero 是否为零（仅看 unscaled，与 scale 无关）。
func (d Decimal) IsZero() bool { return d.unscaled.Sign() == 0 }

// asBigIntAndExponent 对照 Rust BigDecimal::as_bigint_and_exponent：返回 (unscaled, exponent)，value = unscaled × 10^-exponent。
func (d Decimal) asBigIntAndExponent() (int128, int64) {
	return d.unscaled, d.exponent
}

// Cmp 数值比较（忽略 scale 表示差异），返回 -1/0/1。对照 Java BigDecimal.compareTo。
func (d Decimal) Cmp(o Decimal) int {
	au := d.unscaled
	ae := d.exponent
	bu := o.unscaled
	be := o.exponent
	if au.Sign() == 0 && bu.Sign() == 0 {
		return 0
	}
	if au.Sign() != bu.Sign() {
		if au.Sign() < bu.Sign() {
			return -1
		}
		return 1
	}
	// 符号相同
	if ae == be {
		return au.Cmp(bu)
	}
	if ae > be {
		// au vs bu * 10^(ae-be)
		delta := ae - be
		if delta > 38 {
			if au.Sign() > 0 {
				return -1
			}
			return 1
		}
		p := pow10(uint32(delta))
		buShifted, err := bu.Mul(p)
		if err != nil {
			if au.Sign() > 0 {
				return -1
			}
			return 1
		}
		return au.Cmp(buShifted)
	} else {
		// au * 10^(be-ae) vs bu
		delta := be - ae
		if delta > 38 {
			if au.Sign() > 0 {
				return 1
			}
			return -1
		}
		p := pow10(uint32(delta))
		auShifted, err := au.Mul(p)
		if err != nil {
			if au.Sign() > 0 {
				return 1
			}
			return -1
		}
		return auShifted.Cmp(bu)
	}
}

// formatInt128 将 signed int128 格式化为 ASCII 放入 buf
func formatInt128(val int128, buf *[64]byte) []byte {
	if val.Sign() == 0 {
		buf[63] = '0'
		return buf[63:]
	}
	neg := val.hi < 0
	uHi, uLo := absU128(val)

	idx := 63
	ten := uint64(10)
	for uHi > 0 || uLo > 0 {
		var q_hi, q_lo, r uint64
		if uHi < ten {
			q_lo, r = bits.Div64(uHi, uLo, ten)
			q_hi = 0
		} else {
			q_hi = uHi / ten
			rem := uHi % ten
			q_lo, r = bits.Div64(rem, uLo, ten)
		}
		uHi = q_hi
		uLo = q_lo
		buf[idx] = byte('0' + r)
		idx--
	}
	if neg {
		buf[idx] = '-'
		idx--
	}
	return buf[idx+1:]
}

// String 普通十进制文本（非 Java 科学计数法）。
func (d Decimal) String() string {
	u := d.unscaled
	e := d.exponent
	if e == 0 {
		var buf [64]byte
		return string(formatInt128(u, &buf))
	}

	neg := u.hi < 0
	uHi, uLo := absU128(u)

	// 提取无符号十进制数字
	var digitsBuf [48]byte
	idx := 47
	ten := uint64(10)
	tempHi, tempLo := uHi, uLo
	if tempHi == 0 && tempLo == 0 {
		digitsBuf[47] = '0'
		idx = 47
	} else {
		for tempHi > 0 || tempLo > 0 {
			var q_hi, q_lo, r uint64
			if tempHi < ten {
				q_lo, r = bits.Div64(tempHi, tempLo, ten)
				q_hi = 0
			} else {
				q_hi = tempHi / ten
				rem := tempHi % ten
				q_lo, r = bits.Div64(rem, tempLo, ten)
			}
			tempHi = q_hi
			tempLo = q_lo
			digitsBuf[idx] = byte('0' + r)
			idx--
		}
		idx++
	}
	digits := digitsBuf[idx:]

	if e < 0 {
		// value = unscaled × 10^|e|：尾部补 |e| 个 0。
		totalLen := len(digits) + int(-e)
		if neg {
			totalLen++
		}
		var stackBuf [256]byte
		var out []byte
		if totalLen <= 256 {
			out = stackBuf[:totalLen]
		} else {
			out = make([]byte, totalLen)
		}

		wIdx := 0
		if neg {
			out[wIdx] = '-'
			wIdx++
		}
		copy(out[wIdx:], digits)
		wIdx += len(digits)
		for i := 0; i < int(-e); i++ {
			out[wIdx+i] = '0'
		}
		return string(out)
	} else {
		// value = unscaled / 10^e：插入小数点。
		var totalLen int
		if int64(len(digits)) <= e {
			totalLen = 2 + int(e)
		} else {
			totalLen = len(digits) + 1
		}
		if neg {
			totalLen++
		}

		var stackBuf [256]byte
		var out []byte
		if totalLen <= 256 {
			out = stackBuf[:totalLen]
		} else {
			out = make([]byte, totalLen)
		}

		wIdx := 0
		if neg {
			out[wIdx] = '-'
			wIdx++
		}

		if int64(len(digits)) <= e {
			out[wIdx] = '0'
			out[wIdx+1] = '.'
			wIdx += 2
			numZeros := int(e) - len(digits)
			for i := 0; i < numZeros; i++ {
				out[wIdx+i] = '0'
			}
			wIdx += numZeros
			copy(out[wIdx:], digits)
		} else {
			cut := int64(len(digits)) - e
			copy(out[wIdx:], digits[:cut])
			wIdx += int(cut)
			out[wIdx] = '.'
			wIdx++
			copy(out[wIdx:], digits[cut:])
		}
		return string(out)
	}
}

// checkedDecimalExp 校验 10^exp 展开位数不超 MaxDecimalExpansion（防 OOM），返 int。超界 → Scale 错误。
func checkedDecimalExp(exp uint64) (int, error) {
	if exp > MaxDecimalExpansion {
		return 0, errScale("decimal 展开位数 %d 超上限 %d（防 OOM）", exp, MaxDecimalExpansion)
	}
	return int(exp), nil
}

// roundInt128Div 按 mode 把 numAbs / denAbs（均 ≥ 0，denAbs > 0）舍入为带符号商。Unnecessary 遇余数非 0 → 错误。
func roundInt128Div(numAbs, denAbs int128, resultNegative bool, mode RoundingMode) (int128, error) {
	qAbs, rAbs, err := numAbs.Div(denAbs)
	if err != nil {
		return int128{}, err
	}
	increment := false
	if rAbs.Sign() != 0 {
		switch mode {
		case Unnecessary:
			return int128{}, errRoundingNecessary()
		case Up:
			increment = true
		case Down:
			increment = false
		case Ceiling:
			increment = !resultNegative
		case Floor:
			increment = resultNegative
		case HalfUp:
			two := int128{lo: 2, hi: 0}
			twiceR, err := rAbs.Mul(two)
			if err != nil {
				increment = true
			} else {
				increment = twiceR.Cmp(denAbs) >= 0
			}
		case HalfDown:
			two := int128{lo: 2, hi: 0}
			twiceR, err := rAbs.Mul(two)
			if err != nil {
				increment = true
			} else {
				increment = twiceR.Cmp(denAbs) > 0
			}
		case HalfEven:
			two := int128{lo: 2, hi: 0}
			twiceR, err := rAbs.Mul(two)
			var cmp int
			if err != nil {
				cmp = 1
			} else {
				cmp = twiceR.Cmp(denAbs)
			}
			increment = cmp > 0 || (cmp == 0 && (qAbs.lo&1 == 1))
		default:
			return int128{}, errRoundingNecessary()
		}
	}
	if increment {
		qAbs = qAbs.Add(int128{lo: 1, hi: 0})
	}
	if resultNegative {
		if qAbs.hi < 0 && !(qAbs.hi == -1<<63 && qAbs.lo == 0) {
			return int128{}, errOverflow()
		}
		qAbs = qAbs.Neg()
	} else {
		if qAbs.hi < 0 {
			return int128{}, errOverflow()
		}
	}
	return qAbs, nil
}

// setScaleRoundChecked 把 val 舍入到目标 scale，**全程 checked + int128**。对照 Java BigDecimal.setScale(int, mode)。
func setScaleRoundChecked(val Decimal, scale int64, mode RoundingMode) (Decimal, error) {
	unscaled := val.unscaled
	cur := val.exponent
	if unscaled.Sign() == 0 {
		return newDecimal(int128{}, scale), nil
	}
	k, ok := checkedSubI64(scale, cur)
	if !ok {
		return Decimal{}, errScale("decimal scale delta 溢出：target=%d, current=%d", scale, cur)
	}
	if k >= 0 {
		if k > 38 {
			return Decimal{}, errOverflow()
		}
		p := pow10(uint32(k))
		q, err := unscaled.Mul(p)
		if err != nil {
			return Decimal{}, err
		}
		return newDecimal(q, scale), nil
	}
	negK := -k
	if negK > 38 {
		var q int128
		increment := false
		resultNegative := unscaled.Sign() < 0
		switch mode {
		case Unnecessary:
			return Decimal{}, errRoundingNecessary()
		case Up:
			increment = true
		case Ceiling:
			increment = !resultNegative
		case Floor:
			increment = resultNegative
		}
		if increment {
			q = int128{lo: 1, hi: 0}
		}
		if resultNegative {
			q = q.Neg()
		}
		return newDecimal(q, scale), nil
	}
	p := pow10(uint32(negK))
	q, err := roundInt128Div(unscaled.Abs(), p, unscaled.Sign() < 0, mode)
	if err != nil {
		return Decimal{}, err
	}
	return newDecimal(q, scale), nil
}

// checkedSubI64 / checkedAddI64：int64 带溢出检测的减/加（Go 无内建 checked，须手写）。
func checkedSubI64(a, b int64) (int64, bool) {
	r := a - b
	if (b > 0 && r > a) || (b < 0 && r < a) {
		return 0, false
	}
	return r, true
}

func checkedAddI64(a, b int64) (int64, bool) {
	r := a + b
	if (a > 0 && b > 0 && r < 0) || (a < 0 && b < 0 && r >= 0) {
		return 0, false
	}
	return r, true
}

// maxI64 返回较大者。
func maxI64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

// satAddI64 饱和加（对照 Rust saturating_add）：溢出夹到 MinInt64/MaxInt64。
func satAddI64(a, b int64) int64 {
	if r, ok := checkedAddI64(a, b); ok {
		return r
	}
	if a > 0 {
		return int64(^uint64(0) >> 1) // MaxInt64
	}
	return -1 << 63 // MinInt64
}

// checkedAddBD checked Decimal 加/减（subtract=true 为减）。
func checkedAddBD(a, b Decimal, subtract bool) (Decimal, error) {
	au := a.unscaled
	ae := a.exponent
	bu := b.unscaled
	be := b.exponent
	common := maxI64(ae, be)

	aAdj, err := shifted(au, ae, common)
	if err != nil {
		return Decimal{}, err
	}
	bAdj, err := shifted(bu, be, common)
	if err != nil {
		return Decimal{}, err
	}
	var combined int128
	if subtract {
		combined = aAdj.Sub(bAdj)
		if (aAdj.hi < 0) != (bAdj.hi < 0) && (combined.hi < 0) != (aAdj.hi < 0) {
			return Decimal{}, errOverflow()
		}
	} else {
		combined = aAdj.Add(bAdj)
		if (aAdj.hi < 0) == (bAdj.hi < 0) && (combined.hi < 0) != (aAdj.hi < 0) {
			return Decimal{}, errOverflow()
		}
	}
	return newDecimal(combined, common), nil
}

func shifted(u int128, e int64, common int64) (int128, error) {
	if u.Sign() == 0 {
		return int128{}, nil
	}
	delta, ok := checkedSubI64(common, e)
	if !ok {
		return int128{}, errScale("decimal scale delta 溢出：%d-%d", common, e)
	}
	if delta > 38 {
		return int128{}, errOverflow()
	}
	return u.Mul(pow10(uint32(delta)))
}

// checkedMulBD checked Decimal 乘。
func checkedMulBD(a, b Decimal) (Decimal, error) {
	au := a.unscaled
	ae := a.exponent
	bu := b.unscaled
	be := b.exponent
	if au.Sign() == 0 || bu.Sign() == 0 {
		return newDecimal(int128{}, satAddI64(ae, be)), nil
	}
	scale, ok := checkedAddI64(ae, be)
	if !ok {
		return Decimal{}, errScale("decimal 乘法 scale 溢出：%d+%d", ae, be)
	}
	prod, err := au.Mul(bu)
	if err != nil {
		return Decimal{}, err
	}
	return newDecimal(prod, scale), nil
}

// AddDecimal Decimal 加法（精确）。对照 Java add(BigDecimal,BigDecimal)。极端 scale 返错（不 panic）。
func AddDecimal(a, b Decimal) (Decimal, error) { return checkedAddBD(a, b, false) }

// SubtractDecimal Decimal 减法（精确）。对照 Java subtract。
func SubtractDecimal(a, b Decimal) (Decimal, error) { return checkedAddBD(a, b, true) }

// MultiplyDecimal Decimal 乘法（精确）。对照 Java multiply(BigDecimal,BigDecimal)。
func MultiplyDecimal(a, b Decimal) (Decimal, error) { return checkedMulBD(a, b) }

// MultiplyDecimalScale Decimal 乘法，结果对齐到 scale（HALF_UP）。对照 Java multiply(a,b,scale)。
func MultiplyDecimalScale(a, b Decimal, scale int64) (Decimal, error) {
	prod, err := checkedMulBD(a, b)
	if err != nil {
		return Decimal{}, err
	}
	return setScaleRoundChecked(prod, scale, HalfUp)
}

// DivideDecimal Decimal 除法，指定 scale（HALF_UP；避免无限循环小数）。对照 Java divide(a,b,scale)。
func DivideDecimal(a, b Decimal, scale int64) (Decimal, error) {
	return DivideDecimalMode(a, b, scale, HalfUp)
}

// DivideDecimalMode Decimal 除法，指定 scale 与舍入模式。对照 Java divide(a,b,scale,mode)。
func DivideDecimalMode(a, b Decimal, scale int64, mode RoundingMode) (Decimal, error) {
	return divideScaledExact(a, b, scale, mode)
}

// divideScaledExact 按目标 scale **直接用 int128 整数除法 + 舍入**，真任意精度。
func divideScaledExact(a, b Decimal, scale int64, mode RoundingMode) (Decimal, error) {
	if b.IsZero() {
		return Decimal{}, errDivByZero()
	}
	aInt := a.unscaled
	aExp := a.exponent
	bInt := b.unscaled
	bExp := b.exponent
	if aInt.Sign() == 0 {
		return newDecimal(int128{}, scale), nil
	}
	k, ok := checkedSubI64(scale, aExp)
	if !ok {
		return Decimal{}, errScale("decimal 指数溢出：scale=%d, a_exp=%d, b_exp=%d", scale, aExp, bExp)
	}
	k, ok = checkedAddI64(k, bExp)
	if !ok {
		return Decimal{}, errScale("decimal 指数溢出：scale=%d, a_exp=%d, b_exp=%d", scale, aExp, bExp)
	}

	num := aInt
	den := bInt
	if k >= 0 {
		if k > 38 {
			return Decimal{}, errOverflow()
		}
		var err error
		num, err = num.Mul(pow10(uint32(k)))
		if err != nil {
			return Decimal{}, err
		}
	} else {
		negK := -k
		if negK > 38 {
			var q int128
			increment := false
			resultNegative := (num.Sign() < 0) != (den.Sign() < 0)
			switch mode {
			case Unnecessary:
				return Decimal{}, errRoundingNecessary()
			case Up:
				increment = true
			case Ceiling:
				increment = !resultNegative
			case Floor:
				increment = resultNegative
			}
			if increment {
				q = int128{lo: 1, hi: 0}
			}
			if resultNegative {
				q = q.Neg()
			}
			return newDecimal(q, scale), nil
		}
		var err error
		den, err = den.Mul(pow10(uint32(negK)))
		if err != nil {
			return Decimal{}, err
		}
	}
	resultNegative := (num.Sign() < 0) != (den.Sign() < 0)
	q, err := roundInt128Div(num.Abs(), den.Abs(), resultNegative, mode)
	if err != nil {
		return Decimal{}, err
	}
	return newDecimal(q, scale), nil
}

// AlignDecimal Decimal 截到 scale 位（HALF_UP）。对照 Java align(val,scale)。
func AlignDecimal(val Decimal, scale int64) (Decimal, error) {
	return setScaleRoundChecked(val, scale, HalfUp)
}

// AlignUpDecimal Decimal 向上（CEILING）取到 scale。对照 Java alignUp。
func AlignUpDecimal(val Decimal, scale int64) (Decimal, error) {
	return setScaleRoundChecked(val, scale, Ceiling)
}

// AlignDownDecimal Decimal 向下（FLOOR）取到 scale。对照 Java alignDown。
func AlignDownDecimal(val Decimal, scale int64) (Decimal, error) {
	return setScaleRoundChecked(val, scale, Floor)
}

// SumDecimal Decimal 求和，空 → 0。
func SumDecimal(vals []Decimal) (Decimal, error) {
	r := newDecimal(int128{}, 0)
	for i := range vals {
		var err error
		r, err = checkedAddBD(r, vals[i], false)
		if err != nil {
			return Decimal{}, err
		}
	}
	return r, nil
}

// AvgDecimal Decimal 平均值，对齐到 scale（HALF_UP）；空 → 0。
func AvgDecimal(vals []Decimal, scale int64) (Decimal, error) {
	s := newDecimal(int128{}, 0)
	n := int64(0)
	for i := range vals {
		var err error
		s, err = checkedAddBD(s, vals[i], false)
		if err != nil {
			return Decimal{}, err
		}
		n++
	}
	if n == 0 {
		return newDecimal(int128{}, 0), nil
	}
	return divideScaledExact(s, newDecimal(int128{lo: uint64(n), hi: 0}, 0), scale, HalfUp)
}

// ScaleMin 指定精度的最小正值 1×10^-scale。
func ScaleMin(scale int64) Decimal {
	return newDecimal(int128{lo: 1, hi: 0}, scale)
}

// ParseDecimal 解析字符串为 Decimal（精确，对照 Java new BigDecimal(String)）。
// 支持普通十进制与科学计数法（如 "1.5E3"）。
func ParseDecimal(s string) (Decimal, error) {
	return parseDecimalStr(strings.TrimSpace(s))
}

// parseDigitsU128 将十进制数字字符串解析为无符号 128 位整数
func parseDigitsU128(digits string) (uint64, uint64, error) {
	var uHi, uLo uint64
	ten := uint64(10)
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return 0, 0, errParse("非法数字字符")
		}
		d := uint64(digits[i] - '0')
		h0, l0 := bits.Mul64(uLo, ten)
		h1, l1 := bits.Mul64(uHi, ten)
		if h1 != 0 {
			return 0, 0, errParse("溢出")
		}
		mid, carry := bits.Add64(l1, h0, 0)
		if carry != 0 {
			return 0, 0, errParse("溢出")
		}
		l0_new, carry2 := bits.Add64(l0, d, 0)
		mid_new, carry3 := bits.Add64(mid, 0, carry2)
		if carry3 != 0 {
			return 0, 0, errParse("溢出")
		}
		uLo = l0_new
		uHi = mid_new
	}
	return uHi, uLo, nil
}

// parseDecimalStr 自实现精确十进制解析。
func parseDecimalStr(s string) (Decimal, error) {
	if s == "" {
		return Decimal{}, errParse("空字符串")
	}
	orig := s
	neg := false
	if s[0] == '+' || s[0] == '-' {
		neg = s[0] == '-'
		s = s[1:]
	}
	var expPart int64
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		mant := s[:i]
		e := s[i+1:]
		ev, ok := parseIntStrict(e)
		if !ok {
			return Decimal{}, errParse("非法 BigDecimal: %q", orig)
		}
		expPart = ev
		s = mant
	}
	intPart := s
	fracPart := ""
	if i := strings.IndexByte(s, '.'); i >= 0 {
		intPart = s[:i]
		fracPart = s[i+1:]
	}
	if intPart == "" && fracPart == "" {
		return Decimal{}, errParse("非法 BigDecimal: %q", orig)
	}
	digits := intPart + fracPart
	if digits == "" || digits[0] == '+' || digits[0] == '-' {
		return Decimal{}, errParse("非法 BigDecimal: %q", orig)
	}
	uHi, uLo, err := parseDigitsU128(digits)
	if err != nil {
		return Decimal{}, errParse("非法 BigDecimal: %q", orig)
	}

	if neg {
		if uHi > 0x8000000000000000 || (uHi == 0x8000000000000000 && uLo > 0) {
			return Decimal{}, errParse("非法 BigDecimal: %q (溢出)", orig)
		}
	} else {
		if uHi >= 0x8000000000000000 {
			return Decimal{}, errParse("非法 BigDecimal: %q (溢出)", orig)
		}
	}

	var unscaled int128
	if neg {
		lo, carry := bits.Add64(^uLo, 1, 0)
		hi, _ := bits.Add64(^uHi, 0, carry)
		unscaled = int128{lo: lo, hi: int64(hi)}
	} else {
		unscaled = int128{lo: uLo, hi: int64(uHi)}
	}

	scale := int64(len(fracPart)) - expPart
	return newDecimal(unscaled, scale), nil
}

// parseIntStrict 严格解析十进制整数（允许前导 +/-），用于科学计数法指数。
func parseIntStrict(s string) (int64, bool) {
	if s == "" {
		return 0, false
	}
	neg := false
	if s[0] == '+' || s[0] == '-' {
		neg = s[0] == '-'
		s = s[1:]
	}
	if s == "" || !allDigits(s) {
		return 0, false
	}
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, false
	}
	if neg {
		if v > 1<<63 {
			return 0, false
		}
		return -int64(v), true
	}
	if v > (1<<63 - 1) {
		return 0, false
	}
	return int64(v), true
}

func allDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// DecimalFromF64 double → Decimal，**经字符串**精确化。
func DecimalFromF64(v float64) (Decimal, error) {
	if isNonFiniteF64(v) {
		return Decimal{}, errParse("非有限 f64: %v", v)
	}
	// Try fast-path for exact decimal floats
	if v >= -9e15 && v <= 9e15 {
		// Try to find a scale k in [0, 15] such that v * 10^k is an exact integer
		for k := 0; k <= 15; k++ {
			p := math.Pow(10, float64(k))
			scaled := v * p
			if scaled == math.Trunc(scaled) {
				// Verify if it can be represented exactly
				if scaled/p == v {
					val := int64(scaled)
					var unscaled int128
					if val < 0 {
						unscaled = int128{lo: uint64(-val), hi: 0}.Neg()
					} else {
						unscaled = int128{lo: uint64(val), hi: 0}
					}
					return newDecimal(unscaled, int64(k)), nil
				}
			}
		}
	}
	return parseDecimalStr(formatF64Shortest(v))
}

// ── Decimal 后缀便捷函数（String / double 入参）──

func AddDecimalStr(a, b string) (Decimal, error) {
	da, err := ParseDecimal(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := ParseDecimal(b)
	if err != nil {
		return Decimal{}, err
	}
	return AddDecimal(da, db)
}

func AddDecimalF64(a, b float64) (Decimal, error) {
	da, err := DecimalFromF64(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := DecimalFromF64(b)
	if err != nil {
		return Decimal{}, err
	}
	return AddDecimal(da, db)
}

func SubtractDecimalStr(a, b string) (Decimal, error) {
	da, err := ParseDecimal(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := ParseDecimal(b)
	if err != nil {
		return Decimal{}, err
	}
	return SubtractDecimal(da, db)
}

func SubtractDecimalF64(a, b float64) (Decimal, error) {
	da, err := DecimalFromF64(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := DecimalFromF64(b)
	if err != nil {
		return Decimal{}, err
	}
	return SubtractDecimal(da, db)
}

func MultiplyDecimalStr(a, b string) (Decimal, error) {
	da, err := ParseDecimal(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := ParseDecimal(b)
	if err != nil {
		return Decimal{}, err
	}
	return MultiplyDecimal(da, db)
}

func MultiplyDecimalF64(a, b float64) (Decimal, error) {
	da, err := DecimalFromF64(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := DecimalFromF64(b)
	if err != nil {
		return Decimal{}, err
	}
	return MultiplyDecimal(da, db)
}

func MultiplyDecimalStrScale(a, b string, scale int64) (Decimal, error) {
	da, err := ParseDecimal(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := ParseDecimal(b)
	if err != nil {
		return Decimal{}, err
	}
	return MultiplyDecimalScale(da, db, scale)
}

func MultiplyDecimalF64Scale(a, b float64, scale int64) (Decimal, error) {
	da, err := DecimalFromF64(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := DecimalFromF64(b)
	if err != nil {
		return Decimal{}, err
	}
	return MultiplyDecimalScale(da, db, scale)
}

func DivideDecimalStr(a, b string, scale int64) (Decimal, error) {
	da, err := ParseDecimal(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := ParseDecimal(b)
	if err != nil {
		return Decimal{}, err
	}
	return DivideDecimal(da, db, scale)
}

func DivideDecimalF64(a, b float64, scale int64) (Decimal, error) {
	da, err := DecimalFromF64(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := DecimalFromF64(b)
	if err != nil {
		return Decimal{}, err
	}
	return DivideDecimal(da, db, scale)
}

func DivideDecimalStrMode(a, b string, scale int64, mode RoundingMode) (Decimal, error) {
	da, err := ParseDecimal(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := ParseDecimal(b)
	if err != nil {
		return Decimal{}, err
	}
	return DivideDecimalMode(da, db, scale, mode)
}

func DivideDecimalF64Mode(a, b float64, scale int64, mode RoundingMode) (Decimal, error) {
	da, err := DecimalFromF64(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := DecimalFromF64(b)
	if err != nil {
		return Decimal{}, err
	}
	return DivideDecimalMode(da, db, scale, mode)
}

func AlignDecimalStr(val string, scale int64) (Decimal, error) {
	d, err := ParseDecimal(val)
	if err != nil {
		return Decimal{}, err
	}
	return AlignDecimal(d, scale)
}

func AlignDecimalF64(val float64, scale int64) (Decimal, error) {
	d, err := DecimalFromF64(val)
	if err != nil {
		return Decimal{}, err
	}
	return AlignDecimal(d, scale)
}

func AlignUpDecimalStr(val string, scale int64) (Decimal, error) {
	d, err := ParseDecimal(val)
	if err != nil {
		return Decimal{}, err
	}
	return AlignUpDecimal(d, scale)
}

func AlignUpDecimalF64(val float64, scale int64) (Decimal, error) {
	d, err := DecimalFromF64(val)
	if err != nil {
		return Decimal{}, err
	}
	return AlignUpDecimal(d, scale)
}

func AlignDownDecimalStr(val string, scale int64) (Decimal, error) {
	d, err := ParseDecimal(val)
	if err != nil {
		return Decimal{}, err
	}
	return AlignDownDecimal(d, scale)
}

func AlignDownDecimalF64(val float64, scale int64) (Decimal, error) {
	d, err := DecimalFromF64(val)
	if err != nil {
		return Decimal{}, err
	}
	return AlignDownDecimal(d, scale)
}

func SumDecimalStr(vals []string) (Decimal, error) {
	ds := make([]Decimal, len(vals))
	for i, s := range vals {
		d, err := ParseDecimal(s)
		if err != nil {
			return Decimal{}, err
		}
		ds[i] = d
	}
	return SumDecimal(ds)
}

func SumDecimalF64(vals []float64) (Decimal, error) {
	ds := make([]Decimal, len(vals))
	for i, v := range vals {
		d, err := DecimalFromF64(v)
		if err != nil {
			return Decimal{}, err
		}
		ds[i] = d
	}
	return SumDecimal(ds)
}

func AvgDecimalStr(vals []string, scale int64) (Decimal, error) {
	ds := make([]Decimal, len(vals))
	for i, s := range vals {
		d, err := ParseDecimal(s)
		if err != nil {
			return Decimal{}, err
		}
		ds[i] = d
	}
	return AvgDecimal(ds, scale)
}

func AvgDecimalF64(vals []float64, scale int64) (Decimal, error) {
	ds := make([]Decimal, len(vals))
	for i, v := range vals {
		d, err := DecimalFromF64(v)
		if err != nil {
			return Decimal{}, err
		}
		ds[i] = d
	}
	return AvgDecimal(ds, scale)
}

func absU64(x int64) uint64 {
	if x < 0 {
		return uint64(-(x + 1)) + 1
	}
	return uint64(x)
}
