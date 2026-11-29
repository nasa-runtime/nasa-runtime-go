package nabase

import (
	"os"
	"strings"
	"unicode/utf8"
)

// RelaxedEnvKey 业务作用：把配置路径投影为常用的环境变量名。
// 参数说明：
// - key：调用方声明的 UTF-8 配置键。
// 返回：点号和连字符替换为下划线，ASCII 小写字母转换为大写。
func RelaxedEnvKey(key string) string {
	return strings.Map(func(ch rune) rune {
		switch {
		case ch == '.' || ch == '-':
			return '_'
		case ch >= 'a' && ch <= 'z':
			return 'A' + ch - 'a'
		default:
			return ch
		}
	}, key)
}

// LookupEnvRelaxed 业务作用：按明确原键及其环境变量形式读取应用启动配置。
// 参数说明：
// - key：待查的 UTF-8 原键，具有最高优先级。
// 返回：首个有效非空白 UTF-8 文本原样返回。均缺失或无效时返回空值和 false。
func LookupEnvRelaxed(key string) (string, bool) {
	if !utf8.ValidString(key) {
		return "", false
	}
	if value, valid := lookupNonBlankEnv(key); valid {
		return value, true
	}
	relaxed := RelaxedEnvKey(key)
	if relaxed == key {
		return "", false
	}
	return lookupNonBlankEnv(relaxed)
}

// EnvRelaxedOr 业务作用：为可选启动配置提供调用方声明的明确缺省值。
// 参数说明：
// - key：按原名及宽松形式读取的环境变量键。
// - fallback：两种来源均无有效值时返回的原值。
// 返回：已命中的原始文本或给定缺省值。
func EnvRelaxedOr(key, fallback string) string {
	if value, valid := LookupEnvRelaxed(key); valid {
		return value
	}
	return fallback
}

// lookupNonBlankEnv 业务作用：过滤环境来源中不能作为启动配置的值。
// 参数说明：
// - key：本次确切读取的环境变量名。
// 返回：存在非空白 UTF-8 内容时原样返回，缺失或无效时返回空值和 false。
func lookupNonBlankEnv(key string) (string, bool) {
	value, found := os.LookupEnv(key)
	if !found || !utf8.ValidString(value) {
		return "", false
	}
	return NonBlank(value)
}
