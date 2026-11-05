package naml

import (
	"errors"
	"math"
	"strconv"
	"strings"
)

// yamlScalar 业务作用：以固定配置标量规则解释 YAML，不让文档版本指令改变业务类型。
// 参数说明：
// - text：已解码的标量文本，不含引号标记。
// - quoted：引号或块标量是否保护隐式类型。
// - tag：已展开的标准类型后缀；空值表示没有显式类型。
// 返回：有限标量；显式类型非法、整数越界或非有限浮点拒绝。
func yamlScalar(text string, quoted bool, tag string) (any, error) {
	null := text == "" || text == "~" || text == "null" || text == "Null" || text == "NULL"
	boolean, isBoolean := false, false
	switch text {
	case "true", "True", "TRUE":
		boolean, isBoolean = true, true
	case "false", "False", "FALSE":
		isBoolean = true
	}
	if tag != "" {
		switch tag {
		case "str":
			return strings.Clone(text), nil
		case "int":
			value, recognized, err := yamlInteger(text)
			if !recognized {
				return nil, &ConfigError{kind: Format}
			}
			return value, err
		case "bool":
			if isBoolean {
				return boolean, nil
			}
		case "null":
			if null {
				return nil, nil
			}
		case "float":
			value, recognized, err := yamlFloat(text, true)
			if recognized {
				return value, err
			}
		default:
			return nil, &ConfigError{kind: Unsupported}
		}
		return nil, &ConfigError{kind: Format}
	}
	if quoted {
		return strings.Clone(text), nil
	}
	if null {
		return nil, nil
	}
	if isBoolean {
		return boolean, nil
	}
	if value, recognized, err := yamlInteger(text); recognized {
		return value, err
	}
	if value, recognized, err := yamlFloat(text, false); recognized {
		return value, err
	}
	return strings.Clone(text), nil
}

// yamlInteger 业务作用：先完整识别整数语法，再检查精确范围，禁止越界整数退回字符串。
// 参数说明：
// - text：可含一个符号和小写 0b/0o/0x 前缀的数字文本。
// 返回：int64/uint64、是否完整整数语法及范围错误；十进制前导零不表示八进制。
func yamlInteger(text string) (any, bool, error) {
	negative := strings.HasPrefix(text, "-")
	digits := text
	if strings.HasPrefix(digits, "-") || strings.HasPrefix(digits, "+") {
		digits = digits[1:]
	}
	base := 10
	for _, prefix := range []struct {
		text string
		base int
	}{
		{
			text: "0b",
			base: 2,
		},
		{
			text: "0o",
			base: 8,
		},
		{
			text: "0x",
			base: 16,
		},
	} {
		if strings.HasPrefix(digits, prefix.text) {
			digits, base = digits[2:], prefix.base
			break
		}
	}
	if digits == "" {
		return nil, false, nil
	}
	for _, character := range []byte(digits) {
		value := 16
		switch {
		case character >= '0' && character <= '9':
			value = int(character - '0')
		case character >= 'a' && character <= 'f':
			value = int(character-'a') + 10
		case character >= 'A' && character <= 'F':
			value = int(character-'A') + 10
		}
		if value >= base {
			return nil, false, nil
		}
	}
	magnitude, err := strconv.ParseUint(digits, base, 64)
	if err != nil || negative && magnitude > uint64(math.MaxInt64)+1 {
		return nil, true, &ConfigError{kind: Format}
	}
	if !negative {
		return magnitude, true, nil
	}
	if magnitude == uint64(math.MaxInt64)+1 {
		return int64(math.MinInt64), true, nil
	}
	return -int64(magnitude), true, nil
}

// yamlFloat 业务作用：限制 YAML 浮点为十进制有限值，避免 Go 扩展数字语法改变配置合同。
// 参数说明：
// - text：原样数值文本。
// - explicit：是否由标准 float 标签明确要求浮点。
// 返回：float64、是否应按浮点裁决及错误；隐式非数值保持后续字符串处理。
func yamlFloat(text string, explicit bool) (any, bool, error) {
	if !explicit {
		switch text {
		case ".inf", ".Inf", ".INF", "+.inf", "+.Inf", "+.INF", "-.inf", "-.Inf", "-.INF", ".nan", ".NaN", ".NAN":
			return nil, true, &ConfigError{kind: Format}
		}
		if !strings.ContainsAny(text, "0123456789") {
			return nil, false, nil
		}
	}
	if strings.ContainsAny(text, "_xXpP") {
		return nil, false, nil
	}
	value, err := strconv.ParseFloat(text, 64)
	if err == nil && !math.IsNaN(value) && !math.IsInf(value, 0) {
		return value, true, nil
	}
	if explicit || errors.Is(err, strconv.ErrRange) || err == nil {
		return nil, true, &ConfigError{kind: Format}
	}
	return nil, false, nil
}
