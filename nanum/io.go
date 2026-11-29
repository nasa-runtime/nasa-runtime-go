package nanum

import (
	"math"
	"math/big"
	"math/bits"
	"strconv"
	"strings"
)

// I/O 边界：字符串 / f64 → 定点，定点 → 字符串。

// javaMathRound 复刻 Java Math.round(double) = floor(x + 0.5)，**ties 朝 +∞**（非远离零）。
func javaMathRound(x float64) float64 {
	return math.Floor(x + 0.5)
}

// ToFixedStr 业务作用：将标准十进制或科学计数法文本按兼容浮点舍入转换为固定精度金额。
// 参数说明：
// - val：可带首尾空白的原金额文本。
// - scale：目标固定小数位，范围为 0 至 MaxScale。
// 返回：有符号 128 位内的定点系数；非法文本、非有限值、精度或范围错误时无部分结果。
func ToFixedStr(val string, scale uint32) (*big.Int, error) {
	if err := checkScale(scale); err != nil {
		return nil, err
	}
	s := strings.TrimSpace(val)
	// Go 的浮点解析器还接收源码数字分隔符。拒绝这些额外语法可使同一金额在不同端一致通过输入校验。
	if strings.ContainsRune(s, '_') {
		return nil, errParse("非法数字: %q", val)
	}
	if hs := strings.TrimLeft(s, "+-"); strings.HasPrefix(hs, "0x") || strings.HasPrefix(hs, "0X") {
		return nil, errParse("不支持十六进制浮点字面量: %q", val)
	}
	parsed, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return nil, errParse("非法数字: %q", val)
	}
	return ToFixedF64(parsed, scale)
}

// ToFixedF64 f64 → 定点。
func ToFixedF64(val float64, scale uint32) (*big.Int, error) {
	if err := checkScale(scale); err != nil {
		return nil, err
	}
	if math.IsNaN(val) || math.IsInf(val, 0) {
		return nil, errParse("非有限 f64: %v", val)
	}
	scaled := javaMathRound(val * pow10f(scale))
	if math.IsNaN(scaled) || math.IsInf(scaled, 0) {
		return nil, errOverflow()
	}
	if scaled >= 170141183460469231731687303715884105728.0 || scaled < -170141183460469231731687303715884105728.0 {
		return nil, errOverflow()
	}
	r := f64ToInt128(scaled)
	return r.ToBigInt(), nil
}

// ToPlainString 定点 → 易读字符串，**自动去尾零**，整数不带小数点。对照 Java Numeric.toPlainString。
func ToPlainString(fixed *big.Int, scale uint32) (string, error) {
	if err := checkScale(scale); err != nil {
		return "", err
	}
	var zero int128
	ifixed, err := zero.FromBigInt(fixed)
	if err != nil {
		return "", err
	}
	if scale == 0 {
		var buf [64]byte
		return string(formatInt128(ifixed, &buf)), nil
	}
	neg := ifixed.hi < 0
	uHi, uLo := absU128(ifixed)

	unit := pow10(scale)
	uUnit := unit.lo
	var q_hi, q_lo, r_val uint64
	if uHi < uUnit {
		q_lo, r_val = bits.Div64(uHi, uLo, uUnit)
		q_hi = 0
	} else {
		q_hi = uHi / uUnit
		rem := uHi % uUnit
		q_lo, r_val = bits.Div64(rem, uLo, uUnit)
	}
	intPart := int128{lo: q_lo, hi: int64(q_hi)}
	fracPart := int128{lo: r_val, hi: 0}

	if fracPart.Sign() == 0 {
		var buf [64]byte
		intStr := string(formatInt128(intPart, &buf))
		sign := ""
		if neg && intPart.Sign() != 0 {
			sign = "-"
		}
		return sign + intStr, nil
	}

	var fracBuf [32]byte
	idx := 31
	temp := fracPart.lo
	for temp > 0 {
		fracBuf[idx] = byte('0' + (temp % 10))
		temp /= 10
		idx--
	}
	fracStr := string(fracBuf[idx+1:])
	fracStr = padLeftZero(fracStr, int(scale))
	fracStr = strings.TrimRight(fracStr, "0")

	sign := ""
	if neg {
		sign = "-"
	}
	var intPartBuf [64]byte
	intStr := string(formatInt128(intPart, &intPartBuf))
	return sign + intStr + "." + fracStr, nil
}

// padLeftZero 把十进制串 s 左补 '0' 到至少 width 宽。
func padLeftZero(s string, width int) string {
	if len(s) >= width {
		return s
	}
	return strings.Repeat("0", width-len(s)) + s
}

// ==================== 默认精度重载（不传 scale → DefaultScale=8）====================

// ToFixedStrDefault ToFixedStr 默认精度（scale=8）。
func ToFixedStrDefault(val string) (*big.Int, error) { return ToFixedStr(val, DefaultScale) }

// ToFixedF64Default ToFixedF64 默认精度（scale=8）。
func ToFixedF64Default(val float64) (*big.Int, error) { return ToFixedF64(val, DefaultScale) }

// ToPlainStringDefault ToPlainString 默认精度（scale=8）。
func ToPlainStringDefault(fixed *big.Int) (string, error) { return ToPlainString(fixed, DefaultScale) }

// ==================== double → 字符串（中转定点防漂移）====================

// ToPlainStringF64 f64 → 字符串，自动去尾零（先 round 到定点再转，避开 f64 表示噪音）。
func ToPlainStringF64(val float64, scale uint32) (string, error) {
	fixed, err := ToFixedF64(val, scale)
	if err != nil {
		return "", err
	}
	return ToPlainString(fixed, scale)
}

// ToPlainStringF64Default f64 → 字符串，默认精度（scale=8），去尾零。
func ToPlainStringF64Default(val float64) (string, error) {
	return ToPlainStringF64(val, DefaultScale)
}

// ==================== 保尾零 / 定点-显示精度分离 ====================

// ToPlainStringRaw 定点 → 字符串，**保留所有尾零**（固定 scale 位小数）。
func ToPlainStringRaw(fixed *big.Int, scale uint32) (string, error) {
	if err := checkScale(scale); err != nil {
		return "", err
	}
	var zero int128
	ifixed, err := zero.FromBigInt(fixed)
	if err != nil {
		return "", err
	}
	neg := ifixed.hi < 0
	uHi, uLo := absU128(ifixed)
	unit := pow10(scale)
	uUnit := unit.lo
	var q_hi, q_lo, r_val uint64
	if uHi < uUnit {
		q_lo, r_val = bits.Div64(uHi, uLo, uUnit)
		q_hi = 0
	} else {
		q_hi = uHi / uUnit
		rem := uHi % uUnit
		q_lo, r_val = bits.Div64(rem, uLo, uUnit)
	}
	intPart := int128{lo: q_lo, hi: int64(q_hi)}
	fracPart := int128{lo: r_val, hi: 0}

	var b strings.Builder
	if neg {
		b.WriteByte('-')
	}
	var intBuf [64]byte
	b.Write(formatInt128(intPart, &intBuf))
	if scale > 0 {
		b.WriteByte('.')
		var fracBuf [32]byte
		idx := 31
		temp := fracPart.lo
		for temp > 0 {
			fracBuf[idx] = byte('0' + (temp % 10))
			temp /= 10
			idx--
		}
		fracStr := string(fracBuf[idx+1:])
		b.WriteString(padLeftZero(fracStr, int(scale)))
	}
	return b.String(), nil
}

// ToPlainStringRawDisplay 定点 → 字符串，**定点精度与显示精度分离，保尾零**（显示位四舍五入）。
func ToPlainStringRawDisplay(fixed *big.Int, fixedScale uint32, displayScale int32) (string, error) {
	if displayScale == int32(fixedScale) {
		return ToPlainStringRaw(fixed, fixedScale)
	}
	if err := checkScale(fixedScale); err != nil {
		return "", err
	}
	var zero int128
	ifixed, err := zero.FromBigInt(fixed)
	if err != nil {
		return "", err
	}
	m := pow10(fixedScale)
	neg := ifixed.hi < 0
	uHi, uLo := absU128(ifixed)
	uM := m.lo
	var q_hi, q_lo, r_val uint64
	if uHi < uM {
		q_lo, r_val = bits.Div64(uHi, uLo, uM)
		q_hi = 0
	} else {
		q_hi = uHi / uM
		rem := uHi % uM
		q_lo, r_val = bits.Div64(rem, uLo, uM)
	}
	intPart := int128{lo: q_lo, hi: int64(q_hi)}
	fracPart := int128{lo: r_val, hi: 0}

	sign := ""
	if neg {
		sign = "-"
	}
	if displayScale <= 0 {
		rounded := intPart
		two := int128{lo: 2, hi: 0}
		twiceFrac, _ := fracPart.Mul(two)
		if twiceFrac.Cmp(m) >= 0 {
			rounded = rounded.Add(int128{lo: 1, hi: 0})
		}
		var buf [64]byte
		return sign + string(formatInt128(rounded, &buf)), nil
	}
	ds := uint32(displayScale)
	var fracStr string
	if ds >= fixedScale {
		var fracBuf [32]byte
		idx := 31
		temp := fracPart.lo
		for temp > 0 {
			fracBuf[idx] = byte('0' + (temp % 10))
			temp /= 10
			idx--
		}
		s := string(fracBuf[idx+1:])
		s = padLeftZero(s, int(fixedScale))
		s += strings.Repeat("0", int(ds-fixedScale))
		fracStr = s
	} else {
		divisor := pow10(fixedScale - ds)
		halfDiv := divisor.lo >> 1
		truncatedVal := fracPart.lo + halfDiv
		truncatedVal /= divisor.lo
		displayM := pow10(ds)
		if truncatedVal >= displayM.lo {
			intPart = intPart.Add(int128{lo: 1, hi: 0})
			truncatedVal = 0
		}
		var fracBuf [32]byte
		idx := 31
		temp := truncatedVal
		for temp > 0 {
			fracBuf[idx] = byte('0' + (temp % 10))
			temp /= 10
			idx--
		}
		fracStr = string(fracBuf[idx+1:])
		fracStr = padLeftZero(fracStr, int(ds))
	}
	var buf [64]byte
	return sign + string(formatInt128(intPart, &buf)) + "." + fracStr, nil
}

// ToPlainStringDisplay 定点 → 字符串，**定点精度与显示精度分离，去尾零**（显示位四舍五入）。
func ToPlainStringDisplay(fixed *big.Int, fixedScale uint32, displayScale int32) (string, error) {
	if displayScale == int32(fixedScale) {
		return ToPlainString(fixed, fixedScale)
	}
	if err := checkScale(fixedScale); err != nil {
		return "", err
	}
	var zero int128
	ifixed, err := zero.FromBigInt(fixed)
	if err != nil {
		return "", err
	}
	m := pow10(fixedScale)
	neg := ifixed.hi < 0
	uHi, uLo := absU128(ifixed)
	uM := m.lo
	var q_hi, q_lo, r_val uint64
	if uHi < uM {
		q_lo, r_val = bits.Div64(uHi, uLo, uM)
		q_hi = 0
	} else {
		q_hi = uHi / uM
		rem := uHi % uM
		q_lo, r_val = bits.Div64(rem, uLo, uM)
	}
	intPart := int128{lo: q_lo, hi: int64(q_hi)}
	fracPart := int128{lo: r_val, hi: 0}

	sign := ""
	if neg {
		sign = "-"
	}
	if displayScale <= 0 || fracPart.Sign() == 0 {
		rounded := intPart
		if displayScale <= 0 {
			two := int128{lo: 2, hi: 0}
			twiceFrac, _ := fracPart.Mul(two)
			if twiceFrac.Cmp(m) >= 0 {
				rounded = rounded.Add(int128{lo: 1, hi: 0})
			}
		}
		var buf [64]byte
		return sign + string(formatInt128(rounded, &buf)), nil
	}
	ds := uint32(displayScale)
	effectiveScale := fixedScale
	fracVal := fracPart.lo
	if ds < fixedScale {
		effectiveScale = ds
		divisor := pow10(fixedScale - ds)
		halfDiv := divisor.lo >> 1
		fracVal = fracVal + halfDiv
		fracVal /= divisor.lo
		displayM := pow10(ds)
		if fracVal >= displayM.lo {
			intPart = intPart.Add(int128{lo: 1, hi: 0})
			fracVal = 0
		}
	}
	if fracVal == 0 {
		var buf [64]byte
		return sign + string(formatInt128(intPart, &buf)), nil
	}
	for fracVal%10 == 0 {
		fracVal /= 10
		effectiveScale--
	}
	var fracBuf [32]byte
	idx := 31
	temp := fracVal
	for temp > 0 {
		fracBuf[idx] = byte('0' + (temp % 10))
		temp /= 10
		idx--
	}
	fracStr := string(fracBuf[idx+1:])
	fracStr = padLeftZero(fracStr, int(effectiveScale))
	var buf [64]byte
	return sign + string(formatInt128(intPart, &buf)) + "." + fracStr, nil
}

// ToPlainStringRawF64 f64 → 字符串，保尾零（中转定点）。
func ToPlainStringRawF64(val float64, scale uint32) (string, error) {
	fixed, err := ToFixedF64(val, scale)
	if err != nil {
		return "", err
	}
	return ToPlainStringRaw(fixed, scale)
}

// ToPlainStringRawF64Display f64 → 字符串，定点/显示精度分离，保尾零（中转定点）。
func ToPlainStringRawF64Display(val float64, fixedScale uint32, displayScale int32) (string, error) {
	fixed, err := ToFixedF64(val, fixedScale)
	if err != nil {
		return "", err
	}
	return ToPlainStringRawDisplay(fixed, fixedScale, displayScale)
}

// ToPlainStringF64Display f64 → 字符串，定点/显示精度分离，去尾零（中转定点）。
func ToPlainStringF64Display(val float64, fixedScale uint32, displayScale int32) (string, error) {
	fixed, err := ToFixedF64(val, fixedScale)
	if err != nil {
		return "", err
	}
	return ToPlainStringDisplay(fixed, fixedScale, displayScale)
}

// ToBigDecimal 定点 → Decimal（值 = fixed × 10^-scale，scale 位精度）。
func ToBigDecimal(fixed *big.Int, scale uint32) (Decimal, error) {
	if err := checkScale(scale); err != nil {
		return Decimal{}, err
	}
	var zero int128
	u, err := zero.FromBigInt(fixed)
	if err != nil {
		return Decimal{}, err
	}
	return newDecimal(u, int64(scale)), nil
}

// ToBigDecimalDefault 定点 → Decimal，默认精度（scale=8）。
func ToBigDecimalDefault(fixed *big.Int) (Decimal, error) {
	return ToBigDecimal(fixed, DefaultScale)
}
