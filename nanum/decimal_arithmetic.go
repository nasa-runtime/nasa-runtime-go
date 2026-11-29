package nanum

import (
	"math"
	"math/big"
)

// AddDecimal 业务作用：在共同表示精度下精确合并两个十进制数。
// 参数说明：
// - a：左侧加数。
// - b：右侧加数。
// 返回：精确和值及两数中较大的 scale；非零对齐的指数超限时返回 ScaleErr。
func AddDecimal(a, b Decimal) (Decimal, error) {
	return checkedAddBD(a, b, false)
}

// SubtractDecimal 业务作用：在共同表示精度下计算精确十进制差值。
// 参数说明：
// - a：被减数。
// - b：减数。
// 返回：精确差值及两数中较大的 scale；非零对齐的指数超限时返回 ScaleErr。
func SubtractDecimal(a, b Decimal) (Decimal, error) {
	return checkedAddBD(a, b, true)
}

// checkedAddBD 业务作用：在同一份精确系数逻辑中完成加减，先通过非零系数的幂展开门禁。
// 参数说明：
// - a：左侧操作数。
// - b：右侧操作数。
// - subtract：为 true 时从 a 减去 b。
// 返回：共同 scale 的精确结果，任何指数错误均不产生结果。
func checkedAddBD(a, b Decimal, subtract bool) (Decimal, error) {
	scale := max(a.exponent, b.exponent)
	if a.exponent == b.exponent && a.wide == nil && b.wide == nil {
		leftNegative, rightNegative := a.unscaled.hi < 0, b.unscaled.hi < 0
		if subtract {
			value := a.unscaled.Sub(b.unscaled)
			if leftNegative == rightNegative || (value.hi < 0) == leftNegative {
				return newDecimal(value, scale), nil
			}
		} else {
			value := a.unscaled.Add(b.unscaled)
			if leftNegative != rightNegative || (value.hi < 0) == leftNegative {
				return newDecimal(value, scale), nil
			}
		}
	}
	left, err := shiftedDecimalCoefficient(a, scale)
	if err != nil {
		return Decimal{}, err
	}
	right, err := shiftedDecimalCoefficient(b, scale)
	if err != nil {
		return Decimal{}, err
	}
	if subtract {
		left.Sub(left, right)
	} else {
		left.Add(left, right)
	}
	return newDecimalFromOwned(left, scale), nil
}

// shiftedDecimalCoefficient 业务作用：按共同 scale 展开非零系数，零仅保留共同表示资格。
// 参数说明：
// - operand：待精确补尾零的操作数。
// - scale：至少等于该操作数当前 scale 的共同表示精度。
// 返回：供本次算术独占的完整系数；指数超限前不执行系数扩展。
func shiftedDecimalCoefficient(operand Decimal, scale int64) (*big.Int, error) {
	if operand.IsZero() {
		return new(big.Int), nil
	}
	delta, valid := checkedSubI64(scale, operand.exponent)
	if !valid || delta < 0 {
		return nil, errScale("十进制对齐指数越界")
	}
	if delta == 0 {
		return operand.Unscaled(), nil
	}
	power, err := decimalPower10(delta)
	if err != nil {
		return nil, err
	}
	return power.Mul(power, operand.Unscaled()), nil
}

// MultiplyDecimal 业务作用：精确相乘十进制系数并保留两个操作数合成的 scale。
// 参数说明：
// - a：左侧乘数。
// - b：右侧乘数。
// 返回：非零乘积的 scale 越界时失败；任一系数为零时返回使用饱和 scale 的零。
func MultiplyDecimal(a, b Decimal) (Decimal, error) {
	scale, valid := checkedAddI64(a.exponent, b.exponent)
	if a.IsZero() || b.IsZero() {
		if !valid {
			scale = math.MaxInt64
			if a.exponent < 0 {
				scale = math.MinInt64
			}
		}
		return newDecimal(int128{}, scale), nil
	}
	if !valid {
		return Decimal{}, errScale("十进制乘法 scale 越界")
	}
	if a.wide == nil && b.wide == nil {
		if coefficient, err := a.unscaled.Mul(b.unscaled); err == nil {
			return newDecimal(coefficient, scale), nil
		}
	}
	coefficient := a.Unscaled()
	coefficient.Mul(coefficient, b.Unscaled())
	return newDecimalFromOwned(coefficient, scale), nil
}

// MultiplyDecimalScale 业务作用：先计算精确乘积，再按业务要求量化到指定 scale。
// 参数说明：
// - a：左侧乘数。
// - b：右侧乘数。
// - scale：结果目标小数位。
// 返回：按 HalfUp 取整的结果；乘积 scale 或舍入展开越界返回 ScaleErr。
func MultiplyDecimalScale(a, b Decimal, scale int64) (Decimal, error) {
	product, err := MultiplyDecimal(a, b)
	if err != nil {
		return Decimal{}, err
	}
	return setScaleRoundChecked(product, scale, HalfUp)
}

// DivideDecimal 业务作用：以 HalfUp 在目标精度求精确整数比值对应的十进制商。
// 参数说明：
// - a：被除数。
// - b：非零除数。
// - scale：商的目标 scale。
// 返回：目标精度的结果；零除数或超限的幂展开返回相应错误。
func DivideDecimal(a, b Decimal, scale int64) (Decimal, error) {
	return DivideDecimalMode(a, b, scale, HalfUp)
}

// DivideDecimalMode 业务作用：直接计算目标十进制位的商，避免固定中间精度或浮点引入误差。
// 参数说明：
// - a：被除数。
// - b：非零除数。
// - scale：最终商的目标小数位。
// - mode：整数系数除法存在余数时的明确舍入规则。
// 返回：目标 scale 的精确舍入商；除零、指数越界或禁止必要舍入时返回对应错误。
func DivideDecimalMode(a, b Decimal, scale int64, mode RoundingMode) (Decimal, error) {
	if b.IsZero() {
		return Decimal{}, errDivByZero()
	}
	if a.IsZero() {
		return newDecimal(int128{}, scale), nil
	}
	shift, valid := checkedSubI64(scale, a.exponent)
	if valid {
		shift, valid = checkedAddI64(shift, b.exponent)
	}
	if !valid {
		return Decimal{}, errScale("十进制除法指数越界")
	}
	// 在物化完整系数前确认指数幅值，最大负指数也不能因取负溢出绕过展开限制。
	power, err := decimalPower10(shift)
	if err != nil {
		return Decimal{}, err
	}
	num, den := a.Unscaled(), b.Unscaled()
	if shift > 0 {
		num.Mul(num, power)
	} else if shift < 0 {
		den.Mul(den, power)
	}
	coefficient, err := roundDecimalQuotient(num, den, mode)
	if err != nil {
		return Decimal{}, err
	}
	return newDecimalFromOwned(coefficient, scale), nil
}

// AlignDecimal 业务作用：按 HalfUp 把十进制数转换到业务要求的表示精度。
// 参数说明：
// - value：原十进制数。
// - scale：目标小数位，允许负数。
// 返回：目标精度的结果；非零系数指数跨度超限时返回 ScaleErr。
func AlignDecimal(value Decimal, scale int64) (Decimal, error) {
	return setScaleRoundChecked(value, scale, HalfUp)
}

// AlignUpDecimal 业务作用：朝正无穷取整到指定表示精度，适用于向上对齐业务数量。
// 参数说明：
// - value：原十进制数。
// - scale：目标小数位，允许负数。
// 返回：目标精度的结果；非零系数指数跨度超限时返回 ScaleErr。
func AlignUpDecimal(value Decimal, scale int64) (Decimal, error) {
	return setScaleRoundChecked(value, scale, Ceiling)
}

// AlignDownDecimal 业务作用：朝负无穷取整到指定表示精度，适用于向下对齐业务数量。
// 参数说明：
// - value：原十进制数。
// - scale：目标小数位，允许负数。
// 返回：目标精度的结果；非零系数指数跨度超限时返回 ScaleErr。
func AlignDownDecimal(value Decimal, scale int64) (Decimal, error) {
	return setScaleRoundChecked(value, scale, Floor)
}

// setScaleRoundChecked 业务作用：对非零系数扩展或按指定方向舍入，保证指数在预算内。
// 参数说明：
// - value：原十进制数。
// - scale：目标小数位。
// - mode：收缩精度时使用的舍入规则。
// 返回：完整目标表示；零无需展开。指数越界或禁止必要舍入时返回对应错误。
func setScaleRoundChecked(value Decimal, scale int64, mode RoundingMode) (Decimal, error) {
	if value.exponent == scale {
		return value, nil
	}
	if value.IsZero() {
		return newDecimal(int128{}, scale), nil
	}
	shift, valid := checkedSubI64(scale, value.exponent)
	if !valid {
		return Decimal{}, errScale("十进制对齐指数越界")
	}
	// 向两个方向调整都必须通过同一展开预算，不能因极小目标 scale 提前返回假定的零。
	power, err := decimalPower10(shift)
	if err != nil {
		return Decimal{}, err
	}
	coefficient := value.Unscaled()
	if shift > 0 {
		return newDecimalFromOwned(coefficient.Mul(coefficient, power), scale), nil
	}
	rounded, err := roundDecimalQuotient(coefficient, power, mode)
	if err != nil {
		return Decimal{}, err
	}
	return newDecimalFromOwned(rounded, scale), nil
}

// roundDecimalQuotient 业务作用：按原有符号比值求整数商，并在存在余数时精确裁决向哪侧进位。
// 参数说明：
// - numerator：原有符号被除数。
// - denominator：原有符号非零除数。
// - mode：调用方声明的整数舍入模式。
// 返回：采用该模式的独占完整系数；余数非零而禁止舍入时返回 RoundingNecessary。
func roundDecimalQuotient(numerator, denominator *big.Int, mode RoundingMode) (*big.Int, error) {
	var remainder big.Int
	quotient := new(big.Int)
	quotient.QuoRem(numerator, denominator, &remainder)
	if remainder.Sign() == 0 {
		return quotient, nil
	}
	negative := numerator.Sign() != denominator.Sign()
	increment := false
	switch mode {
	case Up:
		increment = true
	case Down:
	case Ceiling:
		increment = !negative
	case Floor:
		increment = negative
	case HalfUp, HalfDown, HalfEven:
		var absoluteDivisor big.Int
		absoluteDivisor.Abs(denominator)
		remainder.Abs(&remainder)
		remainder.Lsh(&remainder, 1)
		comparison := remainder.Cmp(&absoluteDivisor)
		increment = comparison > 0 || (comparison == 0 && (mode == HalfUp || mode == HalfEven && quotient.Bit(0) == 1))
	default:
		return nil, errRoundingNecessary()
	}
	if increment {
		adjustment := int64(1)
		if negative {
			adjustment = -1
		}
		quotient.Add(quotient, big.NewInt(adjustment))
	}
	return quotient, nil
}

// decimalPower10 业务作用：在算术资源门禁内计算原缩放所需的精确幂。
// 参数说明：
// - shift：十进制指数差，方向由调用者决定。
// 返回：10 的指数幅值次方；超限直接返回 ScaleErr，不分配对应位数。
func decimalPower10(shift int64) (*big.Int, error) {
	width := absU64(shift)
	if width > MaxDecimalExpansion {
		return nil, errScale("十进制展开位数 %d 超过 %d", width, MaxDecimalExpansion)
	}
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(width)), nil), nil
}

// checkedSubI64 业务作用：保留有符号 scale 差值的边界，拒绝回绕到其它精度。
// 参数说明：
// - a：被减的原 scale 或目标 scale。
// - b：需要移除的 scale。
// 返回：可精确表示时返回差及 true，否则返回零及 false。
func checkedSubI64(a, b int64) (int64, bool) {
	result := a - b
	if (b > 0 && result > a) || (b < 0 && result < a) {
		return 0, false
	}
	return result, true
}

// checkedAddI64 业务作用：拒绝相乘或相除时组合 scale 越过有符号范围。
// 参数说明：
// - a：前一段有效 scale。
// - b：待叠加的 scale。
// 返回：可精确表示时返回和及 true，否则返回零及 false。
func checkedAddI64(a, b int64) (int64, bool) {
	result := a + b
	if (b > 0 && result < a) || (b < 0 && result > a) {
		return 0, false
	}
	return result, true
}
