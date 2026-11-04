package nanum

import (
	"math"
	"math/big"
)

// 定点算术：加减乘除 + 精度对齐 + 全 RoundingMode。
//
// 方案 P：multiply/divide 的算法**必须与 Java/Rust 一致**——整数部分纯整数（a/m*b / a/b*m），
// **余数部分走 f64**（对照 Java 的 (double) 中转），逐值复刻（含其 f64 量化）。
// add/subtract/align* 是纯整数（Java 也是），不变。

// roundHalfUpF64 余数 f64 → 整数，**逐位复刻 Java Numeric.roundHalfUp** = f>=0 ? floor(f+0.5) : -floor(-f+0.5)。
func roundHalfUpF64(f float64) float64 {
	if f >= 0.0 {
		return math.Floor(f + 0.5)
	}
	return -math.Floor(-f + 0.5)
}

// applyRoundingF64 余数 f64 → 整数舍入（全 8 RoundingMode），逐分支复刻 Java Numeric.applyRounding(double,mode,long)。
// 返回**舍入加数**（调用方再加到 intPart）；HALF_EVEN 的 tie 方向用 intPart 定奇偶。
func applyRoundingF64(frac float64, mode RoundingMode, intPart int128) (int128, error) {
	if frac == 0.0 {
		return int128{}, nil
	}
	neg := frac < 0.0
	abs := frac
	if neg {
		abs = -frac
	}
	floorF := math.Floor(abs)
	floorI := f64ToInt128(floorF)
	diff := abs - floorF
	if diff == 0.0 {
		if neg {
			return floorI.Neg(), nil
		}
		return floorI, nil
	}
	floorPlus1 := floorI.Add(int128{lo: 1, hi: 0})
	var absResult int128
	switch mode {
	case Up:
		absResult = floorPlus1
	case Down:
		absResult = floorI
	case Ceiling:
		if neg {
			absResult = floorI
		} else {
			absResult = floorPlus1
		}
	case Floor:
		if neg {
			absResult = floorPlus1
		} else {
			absResult = floorI
		}
	case HalfUp:
		if diff < 0.5 {
			absResult = floorI
		} else {
			absResult = floorPlus1
		}
	case HalfDown:
		if diff <= 0.5 {
			absResult = floorI
		} else {
			absResult = floorPlus1
		}
	case HalfEven:
		switch {
		case diff < 0.5:
			absResult = floorI
		case diff > 0.5:
			absResult = floorPlus1
		default:
			var candidate int128
			if neg {
				candidate = intPart.Sub(floorI)
			} else {
				candidate = intPart.Add(floorI)
			}
			if candidate.lo&1 == 0 { // 偶
				absResult = floorI
			} else {
				absResult = floorPlus1
			}
		}
	case Unnecessary:
		return int128{}, errRoundingNecessary()
	default:
		return int128{}, errRoundingNecessary()
	}
	if neg {
		return absResult.Neg(), nil
	}
	return absResult, nil
}

// int128ToF64 将 int128 转换为 float64
func int128ToF64(x int128) float64 {
	if x.hi >= 0 {
		return float64(uint64(x.hi))*18446744073709551616.0 + float64(x.lo)
	}
	uHi, uLo := absU128(x)
	return -(float64(uHi)*18446744073709551616.0 + float64(uLo))
}

// f64ToInt128 将 float64 转换为 int128
func f64ToInt128(f float64) int128 {
	neg := f < 0
	if neg {
		f = -f
	}
	const two64 = 18446744073709551616.0
	uHi := uint64(f / two64)
	uLo := uint64(f - float64(uHi)*two64)
	res := int128{lo: uLo, hi: int64(uHi)}
	if neg {
		res = res.Neg()
	}
	return res
}

// ==================== 加 / 减（同 scale，纯整数）====================

// Add 两个**同 scale** 定点数相加。结果超 i128 域返 Overflow。
func Add(a, b *big.Int) (*big.Int, error) {
	var zero int128
	ia, err := zero.FromBigInt(a)
	if err != nil {
		return nil, err
	}
	ib, err := zero.FromBigInt(b)
	if err != nil {
		return nil, err
	}
	r := ia.Add(ib)
	if (ia.hi < 0) == (ib.hi < 0) && (r.hi < 0) != (ia.hi < 0) {
		return nil, errOverflow()
	}
	return r.ToBigInt(), nil
}

// Subtract 两个**同 scale** 定点数相减。结果超 i128 域返 Overflow。
func Subtract(a, b *big.Int) (*big.Int, error) {
	var zero int128
	ia, err := zero.FromBigInt(a)
	if err != nil {
		return nil, err
	}
	ib, err := zero.FromBigInt(b)
	if err != nil {
		return nil, err
	}
	r := ia.Sub(ib)
	if (ia.hi < 0) != (ib.hi < 0) && (r.hi < 0) != (ia.hi < 0) {
		return nil, errOverflow()
	}
	return r.ToBigInt(), nil
}

// ==================== 乘 / 除（定点，默认 HalfUp）====================

// Multiply 两个定点数相乘，结果仍定点（同 scale），默认 **HalfUp**。
func Multiply(a, b *big.Int, scale uint32) (*big.Int, error) {
	if err := checkScale(scale); err != nil {
		return nil, err
	}
	var zero int128
	ia, err := zero.FromBigInt(a)
	if err != nil {
		return nil, err
	}
	ib, err := zero.FromBigInt(b)
	if err != nil {
		return nil, err
	}
	m := pow10(scale)
	q, rem, err := ia.Div(m)
	if err != nil {
		return nil, err
	}
	intPart, err := q.Mul(ib)
	if err != nil {
		return nil, err
	}
	frac := int128ToF64(rem) / pow10f(scale) * int128ToF64(ib)
	addend := f64ToInt128(roundHalfUpF64(frac))
	r := intPart.Add(addend)
	if (intPart.hi < 0) == (addend.hi < 0) && (r.hi < 0) != (intPart.hi < 0) {
		return nil, errOverflow()
	}
	return r.ToBigInt(), nil
}

// MultiplyRounding 定点乘，指定 RoundingMode。
func MultiplyRounding(a, b *big.Int, scale uint32, mode RoundingMode) (*big.Int, error) {
	if err := checkScale(scale); err != nil {
		return nil, err
	}
	var zero int128
	ia, err := zero.FromBigInt(a)
	if err != nil {
		return nil, err
	}
	ib, err := zero.FromBigInt(b)
	if err != nil {
		return nil, err
	}
	m := pow10(scale)
	q, rem, err := ia.Div(m)
	if err != nil {
		return nil, err
	}
	intPart, err := q.Mul(ib)
	if err != nil {
		return nil, err
	}
	frac := int128ToF64(rem) / pow10f(scale) * int128ToF64(ib)
	addend, err := applyRoundingF64(frac, mode, intPart)
	if err != nil {
		return nil, err
	}
	r := intPart.Add(addend)
	if (intPart.hi < 0) == (addend.hi < 0) && (r.hi < 0) != (intPart.hi < 0) {
		return nil, errOverflow()
	}
	return r.ToBigInt(), nil
}

// Divide 两个定点数相除，结果仍定点（同 scale），默认 **HalfUp**。
func Divide(a, b *big.Int, scale uint32) (*big.Int, error) {
	if err := checkScale(scale); err != nil {
		return nil, err
	}
	var zero int128
	ia, err := zero.FromBigInt(a)
	if err != nil {
		return nil, err
	}
	ib, err := zero.FromBigInt(b)
	if err != nil {
		return nil, err
	}
	if ib.Sign() == 0 {
		return nil, errDivByZero()
	}
	m := pow10(scale)
	q, rem, err := ia.Div(ib)
	if err != nil {
		return nil, err
	}
	intPart, err := q.Mul(m)
	if err != nil {
		return nil, err
	}
	frac := int128ToF64(rem) / int128ToF64(ib) * pow10f(scale)
	addend := f64ToInt128(roundHalfUpF64(frac))
	r := intPart.Add(addend)
	if (intPart.hi < 0) == (addend.hi < 0) && (r.hi < 0) != (intPart.hi < 0) {
		return nil, errOverflow()
	}
	return r.ToBigInt(), nil
}

// DivideRounding 定点除，指定 RoundingMode。
func DivideRounding(a, b *big.Int, scale uint32, mode RoundingMode) (*big.Int, error) {
	if err := checkScale(scale); err != nil {
		return nil, err
	}
	var zero int128
	ia, err := zero.FromBigInt(a)
	if err != nil {
		return nil, err
	}
	ib, err := zero.FromBigInt(b)
	if err != nil {
		return nil, err
	}
	if ib.Sign() == 0 {
		return nil, errDivByZero()
	}
	m := pow10(scale)
	q, rem, err := ia.Div(ib)
	if err != nil {
		return nil, err
	}
	intPart, err := q.Mul(m)
	if err != nil {
		return nil, err
	}
	frac := int128ToF64(rem) / int128ToF64(ib) * pow10f(scale)
	addend, err := applyRoundingF64(frac, mode, intPart)
	if err != nil {
		return nil, err
	}
	r := intPart.Add(addend)
	if (intPart.hi < 0) == (addend.hi < 0) && (r.hi < 0) != (intPart.hi < 0) {
		return nil, errOverflow()
	}
	return r.ToBigInt(), nil
}

// MultiplyDefault 定点乘，默认精度（scale=DefaultScale=8）。
func MultiplyDefault(a, b *big.Int) (*big.Int, error) { return Multiply(a, b, DefaultScale) }

// DivideDefault 定点除，默认精度（scale=8）。
func DivideDefault(a, b *big.Int) (*big.Int, error) { return Divide(a, b, DefaultScale) }

// ==================== 精度对齐（纯整数，撮合 tick 对齐）====================

// Align 定点数对齐到更低精度 toScale（仍保持 fromScale 体系表示），默认 **HalfUp**。
func Align(fixed *big.Int, fromScale, toScale uint32) (*big.Int, error) {
	return AlignRounding(fixed, fromScale, toScale, HalfUp)
}

// AlignRounding 精度对齐，指定 RoundingMode。纯整数（除模），无 f64。
func AlignRounding(fixed *big.Int, fromScale, toScale uint32, mode RoundingMode) (*big.Int, error) {
	if err := checkScalePair(fromScale, toScale); err != nil {
		return nil, err
	}
	var zero int128
	ifixed, err := zero.FromBigInt(fixed)
	if err != nil {
		return nil, err
	}
	unit := pow10(fromScale - toScale)
	q, rem, err := ifixed.Div(unit)
	if err != nil {
		return nil, err
	}
	if rem.Sign() == 0 {
		return new(big.Int).Set(fixed), nil
	}
	baseVal, _ := q.Mul(unit)

	neg := ifixed.hi < 0
	absRem := rem.Abs()
	unitU := unit.Abs()

	two := int128{lo: 2, hi: 0}
	twiceRem, _ := absRem.Mul(two)
	cmpHalf := twiceRem.Cmp(unitU)

	var addUnit bool
	switch mode {
	case Up:
		addUnit = true
	case Down:
		addUnit = false
	case Ceiling:
		addUnit = !neg
	case Floor:
		addUnit = neg
	case HalfUp:
		addUnit = cmpHalf >= 0
	case HalfDown:
		addUnit = cmpHalf > 0
	case HalfEven:
		switch {
		case cmpHalf < 0:
			addUnit = false
		case cmpHalf > 0:
			addUnit = true
		default:
			addUnit = q.lo&1 != 0
		}
	case Unnecessary:
		return nil, errRoundingNecessary()
	default:
		return nil, errRoundingNecessary()
	}

	if !addUnit {
		return baseVal.ToBigInt(), nil
	}
	var r int128
	if neg {
		r = baseVal.Sub(unit)
		if (baseVal.hi < 0) != (unit.hi < 0) && (r.hi < 0) != (baseVal.hi < 0) {
			return nil, errOverflow()
		}
	} else {
		r = baseVal.Add(unit)
		if (baseVal.hi < 0) == (unit.hi < 0) && (r.hi < 0) != (baseVal.hi < 0) {
			return nil, errOverflow()
		}
	}
	return r.ToBigInt(), nil
}

// AlignUp 向上对齐（CEILING，朝 +∞）。
func AlignUp(fixed *big.Int, fromScale, toScale uint32) (*big.Int, error) {
	return AlignRounding(fixed, fromScale, toScale, Ceiling)
}

// AlignDown 向下对齐（DOWN，朝零）。
func AlignDown(fixed *big.Int, fromScale, toScale uint32) (*big.Int, error) {
	return AlignRounding(fixed, fromScale, toScale, Down)
}

// IsAligned 定点数是否已对齐到 toScale。
func IsAligned(fixed *big.Int, fromScale, toScale uint32) (bool, error) {
	if err := checkScalePair(fromScale, toScale); err != nil {
		return false, err
	}
	var zero int128
	ifixed, err := zero.FromBigInt(fixed)
	if err != nil {
		return false, err
	}
	unit := pow10(fromScale - toScale)
	_, rem, _ := ifixed.Div(unit)
	return rem.Sign() == 0, nil
}
