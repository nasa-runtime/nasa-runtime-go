package namapper_core

import (
	"math"
	"strconv"
	"strings"
)

// CacheFloat64Arg 业务作用：为实际绑定的有限float64保留最短可回读JSON身份，使整数值浮点数与整数参数分别参与共享缓存。
// 参数说明：
// - name：明确的有界业务参数名。
// - value：实际绑定的float64，保留正负零，不接受NaN或无穷大。
// 返回：不可变浮点参数；非法名称或非有限数拒绝，不把非有限数隐式映射为JSON null。
func CacheFloat64Arg(name string, value float64) (*CacheArg, error) {
	if !orderIdentifier(name, MaxCacheArgNameBytes) || math.IsNaN(value) || math.IsInf(value, 0) {
		return nil, ErrCacheArgInvalid
	}
	encoded := cacheFloat64JSON(value)
	return newScalarCacheArg(name, []byte(encoded), encoded)
}

// cacheFloat64JSON 业务作用：将受检有限数编码为共享JSON数字，固定小数区间和指数写法，避免默认编码策略改变缓存摘要。
// 参数说明：
// - value：已经拒绝NaN及无穷大的float64。
// 返回：最短可回读数字；十进制指数在负五至十五之间使用小数形式，整数值保留.0，其余使用无前导零的带符号指数。
func cacheFloat64JSON(value float64) string {
	if value == 0 {
		if math.Signbit(value) {
			return "-0.0"
		}
		return "0.0"
	}
	scientific := strconv.FormatFloat(value, 'e', -1, 64)
	separator := strings.IndexByte(scientific, 'e')
	exponent, _ := strconv.Atoi(scientific[separator+1:])
	if exponent >= -5 && exponent <= 15 {
		fixed := strconv.FormatFloat(value, 'f', -1, 64)
		// 浮点的整数值仍保留小数点，不能与相同十进制整数的JSON身份合并。
		if strings.IndexByte(fixed, '.') < 0 {
			fixed += ".0"
		}
		return fixed
	}
	if exponent >= 0 {
		return scientific[:separator] + "e+" + strconv.Itoa(exponent)
	}
	return scientific[:separator] + "e" + strconv.Itoa(exponent)
}
