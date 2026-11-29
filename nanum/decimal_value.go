package nanum

import (
	"math/big"
	"math/bits"
	"strconv"
	"strings"
)

// MaxDecimalExpansion 限制算术所需的十进制幂展开位数。
const MaxDecimalExpansion uint64 = 1_000_000

// Decimal 表示精确数值 coefficient × 10^(-scale)，零值为 scale 为零的零。
// 系数可超过有符号 128 位。数值比较使用 Cmp，它忽略系数宽度、表示精度和尾零。
type Decimal struct {
	unscaled int128
	wide     *big.Int
	exponent int64
}

// newDecimal 业务作用：从已有固定宽度系数构造 Decimal，避免放大不需要的系数表示。
// 参数说明：
// - unscaled：可由有符号 128 位精确表示的系数。
// - exponent：表示使用的十进制 scale。
// 返回：独立不可变 Decimal，不展开该 scale。
func newDecimal(unscaled int128, exponent int64) Decimal {
	return Decimal{
		unscaled: unscaled,
		exponent: exponent,
	}
}

// newDecimalFromOwned 业务作用：保留完整精确系数，并在能表示时收敛到固定宽度存储。
// 参数说明：
// - coefficient：由调用方独占、完成后可移交的系数，非空。
// - scale：该系数表示的十进制 scale。
// 返回：保留完整非零系数或零。调用方移交之后不得再写 coefficient。
func newDecimalFromOwned(coefficient *big.Int, scale int64) Decimal {
	if small, err := (int128{}).FromBigInt(coefficient); err == nil {
		return newDecimal(small, scale)
	}
	return Decimal{
		wide:     coefficient,
		exponent: scale,
	}
}

// NewDecimalRaw 业务作用：冻结业务提供的精确系数和十进制 scale，保留超过固定宽度的数值。
// 参数说明：
// - unscaled：调用期间保持稳定的非空整数系数。
// - scale：任意可表示的有符号十进制 scale。
// 返回：与原输入后续修改隔离的 Decimal，构造不展开 scale。空系数指针属于无效调用。
func NewDecimalRaw(unscaled *big.Int, scale int64) Decimal {
	if small, err := (int128{}).FromBigInt(unscaled); err == nil {
		return newDecimal(small, scale)
	}
	return Decimal{
		wide:     new(big.Int).Set(unscaled),
		exponent: scale,
	}
}

// Unscaled 业务作用：交付可供业务独立编码或计算的完整十进制系数。
// 参数说明: 无。
// 返回：独立 big.Int；修改返回值不会影响原 Decimal。
func (d Decimal) Unscaled() *big.Int {
	if d.wide != nil {
		return new(big.Int).Set(d.wide)
	}
	return d.unscaled.ToBigInt()
}

// Scale 业务作用：提供原十进制表示的小数位数，将原系数解释为乘以 10 的负 scale 次方。
// 参数说明: 无。
// 返回：原有符号 scale，保留表示精度。
func (d Decimal) Scale() int64 {
	return d.exponent
}

// IsZero 业务作用：识别任何 scale 下数学上的零，支持算术跳过无意义的幂展开。
// 参数说明: 无。
// 返回：系数为零时返回 true。
func (d Decimal) IsZero() bool {
	return d.sign() == 0
}

// sign 业务作用：读取精确系数符号，供对齐、比较和舍入沿用同一符号。
// 参数说明: 无。
// 返回：负、零、正分别返回 -1、0、1。
func (d Decimal) sign() int {
	if d.wide != nil {
		return d.wide.Sign()
	}
	return d.unscaled.Sign()
}

// Cmp 业务作用：比较两个实际数值，允许不同表示精度和任意有界输入系数。
// 参数说明：
// - other：与接收者比较的精确十进制数。
// 返回：小于、等于或大于时分别返回 -1、0 或 1，比较不会展开极端 scale。
func (d Decimal) Cmp(other Decimal) int {
	leftSign, rightSign := d.sign(), other.sign()
	if leftSign != rightSign {
		if leftSign < rightSign {
			return -1
		}
		return 1
	}
	if leftSign == 0 {
		return 0
	}
	if d.exponent == other.exponent && d.wide == nil && other.wide == nil {
		return d.unscaled.Cmp(other.unscaled)
	}
	left := strings.TrimPrefix(d.coefficientText(), "-")
	right := strings.TrimPrefix(other.coefficientText(), "-")
	// 先比较最高有效位所在的十进制位置，避免为等价比较构造天量尾零。
	width := int64(len(left)) - int64(len(right))
	scale, representable := checkedSubI64(d.exponent, other.exponent)
	if !representable {
		if d.exponent > other.exponent {
			return -leftSign
		}
		return leftSign
	}
	if width != scale {
		if width < scale {
			return -leftSign
		}
		return leftSign
	}
	for index := range max(len(left), len(right)) {
		var leftDigit, rightDigit byte = '0', '0'
		if index < len(left) {
			leftDigit = left[index]
		}
		if index < len(right) {
			rightDigit = right[index]
		}
		if leftDigit < rightDigit {
			return -leftSign
		}
		if leftDigit > rightDigit {
			return leftSign
		}
	}
	return 0
}

// String 业务作用：提供完整数值的普通十进制文本，保留正 scale 的小数位置。
// 参数说明: 无。
// 返回：通常为普通十进制；展开跨度超过 MaxDecimalExpansion 时返回保持原值的指数文本。
func (d Decimal) String() string {
	text := d.coefficientText()
	scale := d.exponent
	if scale == 0 {
		return text
	}
	// 表示允许任意 int64 scale。展示时用同值科学计数法代替超限补零，避免日志或输出触发超大分配。
	if absU64(scale) > MaxDecimalExpansion {
		if scale < 0 {
			return text + "e+" + strconv.FormatUint(absU64(scale), 10)
		}
		return text + "e-" + strconv.FormatInt(scale, 10)
	}
	return decimalPlainText(text, scale)
}

// decimalPlainText 业务作用：把已通过输出补零预算的十进制系数放到实际小数位置。
// 参数说明：
// - text：带可选负号的完整整数系数文本。
// - scale：业务表示的十进制 scale，调用方已确认缺失数字所需的补零数量有界。
// 返回：同值的普通十进制文本，保留小数尾零。
func decimalPlainText(text string, scale int64) string {
	if scale == 0 {
		return text
	}
	if scale < 0 {
		return text + strings.Repeat("0", int(-scale))
	}
	sign := ""
	unsigned, negative := strings.CutPrefix(text, "-")
	if negative {
		sign = "-"
	}
	if int64(len(unsigned)) <= scale {
		return sign + "0." + strings.Repeat("0", int(scale-int64(len(unsigned)))) + unsigned
	}
	cut := len(unsigned) - int(scale)
	return sign + unsigned[:cut] + "." + unsigned[cut:]
}

// coefficientText 业务作用：在比较或显示时读取完整的有符号系数，保持最小固定系数和宽系数的原值。
// 参数说明: 无。
// 返回：无小数点的十进制文本，不展开 scale 或暴露可写内部系数。
func (d Decimal) coefficientText() string {
	if d.wide != nil {
		return d.wide.String()
	}
	var scratch [64]byte
	return string(formatInt128(d.unscaled, &scratch))
}

// formatInt128 业务作用：将固定范围的系数直接写入本次 ASCII 暂存而保留两个符号极值。
// 参数说明：
// - value：待展示的有符号 128 位系数。
// - scratch：当前格式化调用独占的输出数组。
// 返回：指向 scratch 有效正文的十进制切片，调用者需在复用数组之前取得所需副本。
func formatInt128(value int128, scratch *[64]byte) []byte {
	if value.Sign() == 0 {
		scratch[63] = '0'
		return scratch[63:]
	}
	high, low := absU128(value)
	index := 63
	for high != 0 || low != 0 {
		quotientHigh := high / 10
		quotientLow, digit := bits.Div64(high%10, low, 10)
		high, low = quotientHigh, quotientLow
		scratch[index] = byte('0' + digit)
		index--
	}
	if value.Sign() < 0 {
		scratch[index] = '-'
		index--
	}
	return scratch[index+1:]
}

// ParseDecimal 业务作用：从业务十进制或科学计数法文本构造原精确系数与 scale。
// 参数说明：
// - text：带可选符号、小数点和指数的数。系数可有下划线分隔符，首位数字必须显式存在。
// 返回：原十进制值，保留尾零确定的 scale；格式无效或结果 scale 越界时返回 ParseErr。
func ParseDecimal(text string) (Decimal, error) {
	coefficient := text
	exponent := "0"
	if offset := strings.IndexAny(text, "eE"); offset >= 0 {
		coefficient, exponent = text[:offset], text[offset+1:]
	}
	integer, fractional, point := strings.Cut(coefficient, ".")
	if point {
		coefficient = integer + fractional
	}
	first := 0
	if len(coefficient) != 0 && (coefficient[0] == '+' || coefficient[0] == '-') {
		first++
	}
	if len(coefficient) <= first || coefficient[first] < '0' || coefficient[first] > '9' {
		return Decimal{}, errParse("非法十进制文本")
	}
	if strings.ContainsRune(coefficient, '_') {
		coefficient = strings.ReplaceAll(coefficient, "_", "")
	}
	scale, err := decimalTextScale(exponent, len(fractional)-strings.Count(fractional, "_"))
	if err != nil {
		return Decimal{}, err
	}
	value, ok := new(big.Int).SetString(coefficient, 10)
	if !ok {
		return Decimal{}, errParse("非法十进制系数")
	}
	return newDecimalFromOwned(value, scale), nil
}

// decimalTextScale 业务作用：把科学计数法指数和原小数字节合并成可表示的最终 scale。
// 参数说明：
// - exponent：允许符号且只包含 ASCII 数字的原文本。
// - fractionalDigits：原系数小数点后的有效数字数，包括尾零。
// 返回：在 int64 内的 scale；格式不合法或最终精度越界返回 ParseErr。
func decimalTextScale(exponent string, fractionalDigits int) (int64, error) {
	if value, err := strconv.ParseInt(exponent, 10, 64); err == nil {
		if scale, ok := checkedSubI64(int64(fractionalDigits), value); ok {
			return scale, nil
		}
		return 0, errParse("十进制 scale 超出有符号范围")
	}
	// 最终 scale 仍须在 int64 内。只允许必要的额外一位，拒绝为不可能有效的指数分配大整数。
	sign := ""
	if len(exponent) != 0 && (exponent[0] == '+' || exponent[0] == '-') {
		sign, exponent = exponent[:1], exponent[1:]
	}
	exponent = strings.TrimLeft(exponent, "0")
	if len(exponent) == 0 || len(exponent) > 20 {
		return 0, errParse("非法十进制指数")
	}
	value, ok := new(big.Int).SetString(sign+exponent, 10)
	if !ok {
		return 0, errParse("非法十进制指数")
	}
	value.Sub(big.NewInt(int64(fractionalDigits)), value)
	if !value.IsInt64() {
		return 0, errParse("十进制 scale 超出有符号范围")
	}
	return value.Int64(), nil
}

// DecimalFromF64 业务作用：把有效浮点值的最短普通十进制显示转为精确 Decimal。
// 参数说明：
// - value：调用方确定的有限浮点业务数值。
// 返回：可往返该浮点值的十进制显示对应值，NaN 或无穷返回 ParseErr。
func DecimalFromF64(value float64) (Decimal, error) {
	if isNonFiniteF64(value) {
		return Decimal{}, errParse("非有限 f64")
	}
	return ParseDecimal(strconv.FormatFloat(value, 'f', -1, 64))
}
