package nanum

import (
	"math"
	"math/big"
	"strconv"
)

// double（f64）便捷算术段。**对照 Java Numeric 的 double 重载**。
//
// Java 用方法重载区分 long / double / BigDecimal 三套同名 API；Go 无重载，故 f64 段以 *F64 / *FloatXxx 命名区分。
//
// 算法逐值复刻 Java（在 Java long 不溢出域内）：各操作数先 Math.round(x × 10^scale)（ties→+∞，内部走定点防漂移），
// 再 /10^scale 还原 f64。**非有限值（NaN/±Inf）统一返 error**（经 ToFixedF64，与定点 I/O 一致的安全偏离）。
//
// **大有限值偏离（方案 P 既定设计，非缺口）**：Java 经 long 中转，Math.round 超 i64 域会**饱和**再**回绕**；
// 本组件用 big.Int 定点核，不复刻这条 Java 溢出 bug。Java 自身支持域本就限定在 |val×10^scale| < 10^16。

// isNonFiniteF64 NaN 或 ±Inf。
func isNonFiniteF64(v float64) bool {
	return math.IsNaN(v) || math.IsInf(v, 0)
}

// formatF64Shortest 最短往返十进制表示（对照 Rust `format!("{v}")`）。
// 注：Go 'g' 在很大/很小指数时会用科学计数法，ParseDecimal 已支持科学计数法解析。
func formatF64Shortest(v float64) string {
	return strconv.FormatFloat(v, 'g', -1, 64)
}

// mFloat 10^scale 作 f64 因子（scale 已校验 ≤8，精确可表）。
func mFloat(scale uint32) float64 {
	return pow10f(scale)
}

// AddFloat double 加法，scale 位精度（内部走定点防漂移）。对照 Java Numeric.add(double,double,int)。
func AddFloat(a, b float64, scale uint32) (float64, error) {
	af, err := ToFixedF64(a, scale)
	if err != nil {
		return 0, err
	}
	bf, err := ToFixedF64(b, scale)
	if err != nil {
		return 0, err
	}
	sum := new(big.Int).Add(af, bf)
	if err := fitsI128(sum); err != nil {
		return 0, err
	}
	return bigToF64(sum) / mFloat(scale), nil
}

// AddFloatDefault double 加法，默认精度（scale=8）。对照 Java Numeric.add(double,double)。
func AddFloatDefault(a, b float64) (float64, error) { return AddFloat(a, b, DefaultScale) }

// SubtractFloat double 减法，scale 位精度。对照 Java Numeric.subtract(double,double,int)。
func SubtractFloat(a, b float64, scale uint32) (float64, error) {
	af, err := ToFixedF64(a, scale)
	if err != nil {
		return 0, err
	}
	bf, err := ToFixedF64(b, scale)
	if err != nil {
		return 0, err
	}
	diff := new(big.Int).Sub(af, bf)
	if err := fitsI128(diff); err != nil {
		return 0, err
	}
	return bigToF64(diff) / mFloat(scale), nil
}

// SubtractFloatDefault double 减法，默认精度（scale=8）。对照 Java Numeric.subtract(double,double)。
func SubtractFloatDefault(a, b float64) (float64, error) { return SubtractFloat(a, b, DefaultScale) }

// MultiplyFloat double 乘法，scale 位精度（复用定点乘核）。对照 Java Numeric.multiply(double,double,int)。
func MultiplyFloat(a, b float64, scale uint32) (float64, error) {
	af, err := ToFixedF64(a, scale)
	if err != nil {
		return 0, err
	}
	bf, err := ToFixedF64(b, scale)
	if err != nil {
		return 0, err
	}
	r, err := Multiply(af, bf, scale)
	if err != nil {
		return 0, err
	}
	return bigToF64(r) / mFloat(scale), nil
}

// MultiplyFloatDefault double 乘法，默认精度（scale=8）。对照 Java Numeric.multiply(double,double)。
func MultiplyFloatDefault(a, b float64) (float64, error) { return MultiplyFloat(a, b, DefaultScale) }

// DivideFloat double 除法，scale 位精度（复用定点除核；b 折定点为 0 → DivByZero）。
// 对照 Java Numeric.divide(double,double,int)。
func DivideFloat(a, b float64, scale uint32) (float64, error) {
	af, err := ToFixedF64(a, scale)
	if err != nil {
		return 0, err
	}
	bf, err := ToFixedF64(b, scale)
	if err != nil {
		return 0, err
	}
	r, err := Divide(af, bf, scale)
	if err != nil {
		return 0, err
	}
	return bigToF64(r) / mFloat(scale), nil
}

// DivideFloatDefault double 除法，默认精度（scale=8）。对照 Java Numeric.divide(double,double)。
func DivideFloatDefault(a, b float64) (float64, error) { return DivideFloat(a, b, DefaultScale) }

// AlignFloat double 截取到 scale 位（HALF_UP/ties→+∞）。对照 Java Numeric.align(double,int)。
func AlignFloat(val float64, scale uint32) (float64, error) {
	f, err := ToFixedF64(val, scale)
	if err != nil {
		return 0, err
	}
	return bigToF64(f) / mFloat(scale), nil
}

// AlignUpFloat double 向上截取到 scale 位（ceil）。对照 Java Numeric.alignUp(double,int)。
// 非有限值返 error（同 ToFixedF64 安全偏离）。
func AlignUpFloat(val float64, scale uint32) (float64, error) {
	if err := checkScale(scale); err != nil {
		return 0, err
	}
	if isNonFiniteF64(val) {
		return 0, errParse("非有限 f64: %v", val)
	}
	f := mFloat(scale)
	return math.Ceil(val*f) / f, nil
}

// AlignDownFloat double 向下截取到 scale 位（floor）。对照 Java Numeric.alignDown(double,int)。
// 非有限值返 error。
func AlignDownFloat(val float64, scale uint32) (float64, error) {
	if err := checkScale(scale); err != nil {
		return 0, err
	}
	if isNonFiniteF64(val) {
		return 0, errParse("非有限 f64: %v", val)
	}
	f := mFloat(scale)
	return math.Floor(val*f) / f, nil
}

func bigToF64(v *big.Int) float64 {
	var zero int128
	i128, _ := zero.FromBigInt(v)
	return int128ToF64(i128)
}
