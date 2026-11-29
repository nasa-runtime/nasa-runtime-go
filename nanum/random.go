package nanum

import (
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
)

// 随机：整数 + 定点步长。用 math/rand/v2（非 Java 的 Math.random() 弱 RNG）。

// NextInt [min, max] 闭区间随机整数（两端含）。对照 Java Numeric.nextInt(min,max)。
//
// min == max 返 min；min > max → RangeErr（对照 Java 抛 IllegalArgumentException）。
//
// **min > max 不静默返 min**，让调用方明确处置非法范围。
// **max == MaxInt32 正常工作**：Go rand 区间是半开 [lo, hi)，闭区间 [min,max] 需 +1 成 [min, max+1)；
// 当 max==MaxInt32 时 max+1 在 int32 会溢出，使用 int64 计算闭区间宽度。
func NextInt(min, max int32) (int32, error) {
	if min == max {
		return min, nil
	}
	if min > max {
		return 0, errRange("NextInt: min(%d) > max(%d)", min, max)
	}
	// 用 int64 计算宽度，避免 max==MaxInt32 时 (max-min+1) 溢出。
	width := int64(max) - int64(min) + 1 // ∈ [2, 2^32]
	offset := rand.Int64N(width)         // [0, width)
	return int32(int64(min) + offset), nil
}

// NextIntMax [0, max] 闭区间随机整数。对照 Java Numeric.nextInt(max)。
//
// max < 0 → RangeErr（经 NextInt(0, max) 的 min>max 判定）；max == MaxInt32 正常（见 NextInt）。
func NextIntMax(max int32) (int32, error) {
	return NextInt(0, max)
}

// RandomStep 在最小精度位上取步长随机值，范围 [min, (step-1)×min]（min=10^-scale）。对照 Java randomStep(long,scale)。
//
// step<=0 → ScaleMin(scale)；rand==0 时也返回 min（不返 0，与 Java 一致）。构造不展开，任意 int64 scale 安全。
func RandomStep(step, scale int64) Decimal {
	if step <= 0 {
		return ScaleMin(scale)
	}
	r := rand.Int64N(step) // [0, step)
	unscaled := r
	if r == 0 {
		unscaled = 1
	}
	return newDecimal(int128{lo: uint64(unscaled), hi: 0}, scale)
}

// RandomStepDecimal BigDecimal 步长版，对照 Java randomStep(BigDecimal step, int scale) = randomStep(step.longValue(), scale)。
//
// step 先按 Java BigDecimal.longValue()（朝零截断取整数部分）取 int64；**超 i64 域时按符号饱和**
// （有意安全偏离 Java 的低 64 位回绕——回绕对“步长”无意义且易出错）。
func RandomStepDecimal(step Decimal, scale int64) Decimal {
	return RandomStep(decimalToI64Saturating(step), scale)
}

// decimalToI64Saturating 业务作用：为随机步长上界取得朝零截断和饱和转换的整数值。
// 参数说明：
// - v：待提取整数部分的十进制值，可有宽系数或极端 scale。
// 返回：可表示的整数部分，超界按符号饱和。无需展开大指数或把宽系数转换成另一个大整数。
func decimalToI64Saturating(v Decimal) int64 {
	sign := v.sign()
	if sign == 0 {
		return 0
	}
	exponent := v.exponent
	saturate := int64(math.MaxInt64)
	if sign < 0 {
		saturate = math.MinInt64
	}
	digits := strings.TrimPrefix(v.coefficientText(), "-")
	var intStr string
	if exponent > 0 {
		// 值 = unscaled / 10^exponent：去掉末 exponent 位即整数部分（朝零截断）。
		d := int64(len(digits))
		if d <= exponent {
			return 0 // |值| < 1
		}
		intStr = digits[:d-exponent]
	} else {
		// 值 = unscaled × 10^|exponent|：整数部分 = unscaled 后接 |exponent| 个 0。
		shift := absU64(exponent)
		if shift >= 19 {
			return saturate // ≥ 10^19 必超 i64
		}
		intStr = digits + strings.Repeat("0", int(shift))
	}
	if len(intStr) > 19 {
		return saturate
	}
	if sign < 0 {
		intStr = "-" + intStr
	}
	result, err := strconv.ParseInt(intStr, 10, 64)
	if err != nil {
		return saturate
	}
	return result
}
