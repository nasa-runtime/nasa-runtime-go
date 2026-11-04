// Package nanum 提供定点、大整数与兼容浮点舍入工具。
// 数值范围、scale 与舍入规则由具体 API 明确校验，跨语言交换需保留对应数值与编码合同。
package nanum

import (
	"fmt"
	"math/big"
	"strconv"
)

// DefaultScale 撮合默认精度（×10^8），对照 Java Numeric.DEFAULT_FIXED_SCALE。
const DefaultScale uint32 = 8

// MaxScale 定点 scale 上限 = 8，对齐 Java Numeric.MAX_FIXED_SCALE。
// scale > 8 时 Java 直接抛异常（且 f64 的 10^s 超安全整数域），本组件同样返 Scale 错误。
const MaxScale uint32 = 8

// RoundingMode 舍入模式，语义对齐 java.math.RoundingMode / BigDecimal。
type RoundingMode int

const (
	// Up 始终远离零（进位）。
	Up RoundingMode = iota
	// Down 始终朝零（截断）。
	Down
	// Ceiling 朝 +∞。
	Ceiling
	// Floor 朝 −∞。
	Floor
	// HalfUp 四舍五入，tie 远离零（默认）。
	HalfUp
	// HalfDown 五舍六入，tie 朝零。
	HalfDown
	// HalfEven 银行家舍入，tie 朝最近偶数。
	HalfEven
	// Unnecessary 断言无需舍入：若实际需要舍入则返 RoundingNecessary。
	Unnecessary
)

// ErrorKind 区分定点算术错误的类别（对照 Rust NumericError 的枚举变体）。
type ErrorKind int

const (
	// Overflow 范围溢出（操作数超出 i128 等价域）。
	Overflow ErrorKind = iota
	// DivByZero 除数为零。
	DivByZero
	// ScaleErr 非法 scale（越界 [0, MaxScale] 或 toScale > fromScale 等）。
	ScaleErr
	// ParseErr 字符串解析失败（非法数字格式）。
	ParseErr
	// RoundingNecessary RoundingMode=Unnecessary 下却需要舍入。
	RoundingNecessary
	// RangeErr 非法范围（NextInt 的 min > max 等，对照 Java IllegalArgumentException）。
	RangeErr
)

// NumericError 定点算术错误。用 Go error + Kind 区分类别（替代 Rust enum）。
type NumericError struct {
	// Kind 错误类别。
	Kind ErrorKind
	// Msg 可选的补充信息（如非法 scale 的具体值）。
	Msg string
}

func (e *NumericError) Error() string {
	switch e.Kind {
	case Overflow:
		return "numeric overflow (超出 i128 等价范围)"
	case DivByZero:
		return "division by zero"
	case ScaleErr:
		return "invalid scale: " + e.Msg
	case ParseErr:
		return "parse error: " + e.Msg
	case RoundingNecessary:
		return "rounding necessary but mode = Unnecessary"
	case RangeErr:
		return "invalid range: " + e.Msg
	default:
		return "unknown numeric error"
	}
}

var (
	errOverflowVal          = &NumericError{Kind: Overflow}
	errDivByZeroVal         = &NumericError{Kind: DivByZero}
	errRoundingNecessaryVal = &NumericError{Kind: RoundingNecessary}
)

// 便捷构造器（私有），让各处错误返回保持简洁一致。
func errOverflow() error  { return errOverflowVal }
func errDivByZero() error { return errDivByZeroVal }
func errScale(format string, args ...any) error {
	return &NumericError{Kind: ScaleErr, Msg: fmt.Sprintf(format, args...)}
}
func errParse(format string, args ...any) error {
	return &NumericError{Kind: ParseErr, Msg: fmt.Sprintf(format, args...)}
}
func errRoundingNecessary() error { return errRoundingNecessaryVal }
func errRange(format string, args ...any) error {
	return &NumericError{Kind: RangeErr, Msg: fmt.Sprintf(format, args...)}
}

// ==================== i128 边界（Rust 用 i128，Go 用 big.Int + 范围校验复刻）====================

// i128 的上下界。Rust 定点 mantissa 是 i128：[-2^127, 2^127-1]。
// Go 用 big.Int 做 mantissa，但为了与 Rust 逐值一致（超 i128 域返 Overflow，而非任意精度地往上长），
// 在每个会“收口成定点值”的出口用 fitsI128 校验。
var (
	i128Min = new(big.Int).Neg(new(big.Int).Lsh(big.NewInt(1), 127))                // -2^127
	i128Max = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 127), big.NewInt(1)) // 2^127-1
)

// fitsI128 校验 big.Int 是否落在 i128 域内。超界返 Overflow（与 Rust checked_* 越界返 Err 对齐）。
func fitsI128(v *big.Int) error {
	if v.Cmp(i128Min) < 0 || v.Cmp(i128Max) > 0 {
		return errOverflow()
	}
	return nil
}

// ==================== 共享只读常量 / 池（减少 GC 堆分配）====================

// bigOne / bigTen 为**只读**共享 big.Int，仅可作运算操作数（Add/QuoRem/Cmp 等不修改入参）。
// 严禁原地修改（任何 z.Op(bigOne, …) 把它当接收者 z）。替代热路径里反复 big.NewInt(1)/big.NewInt(10)。
var (
	bigOne = big.NewInt(1)
	bigTen = big.NewInt(10)
)

// ==================== scale 工具 ====================

// pow10Cache 预算 10^0..10^MaxScale 的共享**只读** big.Int（scale 恒 ≤ 8），免每次 Exp + 分配。
var pow10Cache = func() [MaxScale + 1]*big.Int {
	var t [MaxScale + 1]*big.Int
	for i := range t {
		t[i] = new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(i)), nil)
	}
	return t
}()

// pow10BigIntFixed 返回 10^scale（big.Int）。scale ≤ MaxScale 时直接返回**共享只读**缓存实例——
// 调用方禁止原地修改返回值（现有调用均以其作只读操作数，如 Quo/Rem/Cmp/Sub）。
func pow10BigIntFixed(scale uint32) *big.Int {
	if scale <= MaxScale {
		return pow10Cache[scale]
	}
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil)
}

// pow10fTable 预算 10^0..10^8 的 f64（均在 f64 安全整数域内，精确可表）。
var pow10fTable = [MaxScale + 1]float64{1, 10, 100, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8}

// pow10f 返回 10^scale 的 float64（scale≤8 时精确可表）。专供 f64 舍入路径用。
func pow10f(scale uint32) float64 {
	if scale <= MaxScale {
		return pow10fTable[scale]
	}
	// scale>8 理论不会到（调用方先 checkScale），保留累乘兜底以防误用。
	p := 1.0
	for i := uint32(0); i < scale; i++ {
		p *= 10
	}
	return p
}

// checkScale 校验单 scale ∈ [0, MaxScale]。
func checkScale(scale uint32) error {
	if scale > MaxScale {
		return errScale("scale 必须 ∈ [0, %d]，实际 %d", MaxScale, scale)
	}
	return nil
}

// checkScalePair 校验双 scale（align*）：fromScale ∈ [0, Max]，toScale ∈ [0, fromScale]。
func checkScalePair(fromScale, toScale uint32) error {
	if err := checkScale(fromScale); err != nil {
		return err
	}
	if toScale > fromScale {
		return errScale("toScale 必须 ∈ [0, fromScale=%d]，实际 %d", fromScale, toScale)
	}
	return nil
}

// ==================== 整数工具（纯整数，无保真歧义）====================

// StringSize 返回整数的十进制字符串长度，**负数比正数多 1 位**（算上负号）。
// 对照 Java Numeric.stringSize。例：StringSize(0)=1、StringSize(999)=3、StringSize(-12)=3。
//
// 入参用 int64，覆盖 Java long 域（含 MinInt64）；直接用 strconv 正确输出，无取负溢出。
func StringSize(num int64) int {
	return len(strconv.FormatInt(num, 10))
}

// IsEven 是否偶数。对照 Java Numeric.isEven。
//
// 注意：取最低位用 `num & 1` 与 Java/Rust 一致（负奇数如 -3 在补码下最低位仍为 1，故 IsEven(-3)=false）。
func IsEven(num int64) bool {
	return num&1 == 0
}

// IsOdd 是否奇数。对照 Java Numeric.isOdd。
func IsOdd(num int64) bool {
	return num&1 != 0
}

// CopyToCharArray 把整数 number 的十进制 ASCII 字节（负数含 '-'）写入 chars[start:]，返回写入长度。
// 对照 Java Numeric.copyToCharArray(long,char[],int)。
//
// 安全偏离：MinInt64 直接经 strconv.FormatInt 输出正确的 -9223372036854775808，
// **不复刻 Java `number = -number` 对 Long.MIN_VALUE 取负溢出的 bug**（Java 那条会算错）。
//
// 若 chars[start:] 容量不足会 panic（切片越界，与 Java ArrayIndexOutOfBounds 一致）。
func CopyToCharArray(number int64, chars []byte, start int) int {
	return CopyToCharArrayWithLen(number, StringSize(number), chars, start)
}

// CopyToCharArrayWithLen 同 CopyToCharArray，但显式给定 length（对照 Java copyToCharArray(long,int,char[],int)）。
// Java 用 length 预定位 charPos=start+length 再右往左填，故字节**右对齐**写入 chars[start:start+length]。
// length 应 = StringSize(number)；传过大则左侧位保持原值，与 Java 一致。
func CopyToCharArrayWithLen(number int64, length int, chars []byte, start int) int {
	s := strconv.FormatInt(number, 10)
	end := start + length
	// 右对齐：写到 [end-len(s), end)。
	copy(chars[end-len(s):end], s)
	return length
}
