package nanum

import (
	"cmp"
	"math"
)

// ==================== 比较（对照 Java Numeric.eq/ne/gt/ge/lt/le → Compares）====================
//
// Java Compares 泛型 T extends Comparable<T>，用 compareTo。Go 用 cmp.Ordered 泛型约束。
// 这些泛型版适配整数 / 字符串等正常可比类型，与 Java 一致。
//
// 但 float64 的 NaN 在 Go 的 `<`/`>`/`==` 下与 Java Double.compareTo 总序不同（Go 下 NaN 比较全 false）；
// 完整迁移用专用族 EqF64/NeF64/GtF64/GeF64/LtF64/LeF64（复刻 Double.compare 总序）。
//
// Java Compares.* 还有 null→false 分支；Go 无 null，自然不需要。

// Eq 相等。对照 Java Numeric.eq（compareTo==0）。
func Eq[T comparable](a, b T) bool { return a == b }

// Ne 不等。对照 Java Numeric.ne。
func Ne[T comparable](a, b T) bool { return a != b }

// Gt 大于。对照 Java Numeric.gt。
func Gt[T cmp.Ordered](a, b T) bool { return a > b }

// Ge 大于等于。对照 Java Numeric.ge。
func Ge[T cmp.Ordered](a, b T) bool { return a >= b }

// Lt 小于。对照 Java Numeric.lt。
func Lt[T cmp.Ordered](a, b T) bool { return a < b }

// Le 小于等于。对照 Java Numeric.le。
func Le[T cmp.Ordered](a, b T) bool { return a <= b }

// ── f64 专用比较：复刻 Java Double.compare 总序 ──
//
// Java Double.compare 是一个**全序**：NaN 等于 NaN 且大于一切（包括 +Inf），且 -0.0 < 0.0。
// Go 原生 `<`/`>`/`==` 对 NaN 返回 false、对 ±0.0 视为相等，与之不同。
// 故完整迁移用此族（用户：必须全量迁移）。

// javaDoubleCompare 复刻 java.lang.Double.compare(a, b)：
// 先按 </> 判；相等或含 NaN/±0 时落到**规范化位模式**比较——
// 所有 NaN 归一为同一 NaN（故 NaN==NaN、NaN > 一切非 NaN），-0.0 位模式为负（故 -0.0 < 0.0）。
func javaDoubleCompare(a, b float64) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	// 等价或含 NaN/±0：用 Java doubleToLongBits 语义（NaN 规范化，不区分 payload/符号）。
	ba := canonicalBits(a)
	bb := canonicalBits(b)
	switch {
	case ba < bb:
		return -1
	case ba > bb:
		return 1
	default:
		return 0
	}
}

// canonicalBits 取 f64 的规范化位模式（int64）：NaN 一律归一为 canonical NaN，其余取原始位。
// 对照 Java Double.doubleToLongBits（会把所有 NaN 折叠为 0x7ff8000000000000）。
func canonicalBits(v float64) int64 {
	if math.IsNaN(v) {
		v = math.NaN() // Go math.NaN() 的位模式即 canonical NaN
	}
	return int64(math.Float64bits(v))
}

// EqF64 f64 相等，Java Double.compareTo==0 语义（NaN==NaN 为真）。对照 Java Numeric.eq。
func EqF64(a, b float64) bool { return javaDoubleCompare(a, b) == 0 }

// NeF64 f64 不等（= !EqF64）。对照 Java Numeric.ne。
func NeF64(a, b float64) bool { return !EqF64(a, b) }

// GtF64 f64 大于，Java compareTo>0（NaN > 任意非 NaN）。对照 Java Numeric.gt。
func GtF64(a, b float64) bool { return javaDoubleCompare(a, b) > 0 }

// GeF64 f64 大于等于，Java compareTo>=0。对照 Java Numeric.ge。
func GeF64(a, b float64) bool { return javaDoubleCompare(a, b) >= 0 }

// LtF64 f64 小于（Java lt = !ge）。对照 Java Numeric.lt。
func LtF64(a, b float64) bool { return !GeF64(a, b) }

// LeF64 f64 小于等于（Java le = !gt）。对照 Java Numeric.le。
func LeF64(a, b float64) bool { return !GtF64(a, b) }
