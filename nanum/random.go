package nanum

import (
	"math/big"
	"math/rand/v2"
)

// 随机：整数 + 定点步长。用 math/rand/v2（非 Java 的 Math.random() 弱 RNG）。

// NextInt [min, max] 闭区间随机整数（两端含）。对照 Java Numeric.nextInt(min,max)。
//
// min == max 返 min；min > max → RangeErr（对照 Java 抛 IllegalArgumentException）。
//
// **min > max 不静默返 min**——静默会吞掉上游范围/配置 bug。
// **max == MaxInt32 正常工作**：Go rand 区间是半开 [lo, hi)，闭区间 [min,max] 需 +1 成 [min, max+1)；
// 当 max==MaxInt32 时 max+1 在 int32 会溢出，故用 int64 计算宽度避免溢出（对 Java max+1 溢出 bug 的有意修正）。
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

// decimalToI64Saturating Java BigDecimal.longValue() 等价：**朝零截断**取整数部分，超 i64 域**按符号饱和**。
//
// 纯位数 / 字符串运算实现，不展开 10^exp（避免 OOM）。如 3×10^(MaxInt64+1) 的真实值是 3（exponent 极小）。
func decimalToI64Saturating(v Decimal) int64 {
	unscaled, exponent := v.asBigIntAndExponent()
	if unscaled.Sign() == 0 {
		return 0
	}
	negative := unscaled.hi < 0
	const maxI64 = int64(^uint64(0) >> 1)
	const minI64 = -maxI64 - 1
	saturate := maxI64
	if negative {
		saturate = minI64
	}
	digits := new(big.Int).Abs(unscaled.ToBigInt()).String() // 无符号十进制位串（unscaled 已物化，无 OOM 放大）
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
		intStr = digits + repeatZero(int(shift))
	}
	// intStr 为无符号整数文本；> i64 域（含位数超 i128）即饱和。
	mag := new(big.Int)
	if _, ok := mag.SetString(intStr, 10); !ok {
		return saturate
	}
	if negative {
		mag.Neg(mag)
	}
	// clamp 到 [minI64, maxI64]。
	bigMax := big.NewInt(maxI64)
	bigMin := big.NewInt(minI64)
	if mag.Cmp(bigMax) > 0 {
		return maxI64
	}
	if mag.Cmp(bigMin) < 0 {
		return minI64
	}
	return mag.Int64()
}

func repeatZero(n int) string {
	if n <= 0 {
		return ""
	}
	b := make([]byte, n)
	for i := range b {
		b[i] = '0'
	}
	return string(b)
}
