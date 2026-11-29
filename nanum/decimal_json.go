package nanum

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
)

const (
	decimalJSONLeadingZeros  = 5
	decimalJSONTrailingZeros = 15
)

// MarshalJSON 业务作用：把十进制值写成可跨语言读取的精确 JSON 字符串，避免数值被转换为浮点。
// 参数说明: 无。
// 返回：保留值及显著小数尾零的 JSON 字符串。零用 "0" 表示，极端 scale 使用有界指数形式。
func (d Decimal) MarshalJSON() ([]byte, error) {
	return strconv.AppendQuote(nil, d.decimalJSONText()), nil
}

// UnmarshalJSON 业务作用：从完整 JSON 字符串或数字原文读取精确十进制系数和 scale。
// 参数说明：
// - body：包含一个 JSON 字符串或数字的完整原始载荷。
// 返回：成功后替换接收者；null、其它类型、非法文本或范围错误时保留原值。
func (d *Decimal) UnmarshalJSON(body []byte) error {
	if d == nil {
		return errParse("缺少十进制 JSON 接收者")
	}
	if !json.Valid(body) {
		return errParse("非法十进制 JSON")
	}
	value := bytes.TrimSpace(body)
	var text string
	switch {
	case value[0] == '"':
		if err := json.Unmarshal(value, &text); err != nil {
			return errParse("非法十进制 JSON 字符串")
		}
	case value[0] == '-' || (value[0] >= '0' && value[0] <= '9'):
		// 直接读取数字 token 的原文本，保留二进制浮点无法表示的宽系数和小数尾零。
		text = string(value)
	default:
		return errParse("十进制 JSON 需要字符串或数字")
	}
	decimal, err := ParseDecimal(text)
	if err != nil {
		return err
	}
	*d = decimal
	return nil
}

// decimalJSONText 业务作用：按十进制 JSON 字符串合同选择普通、科学或系数指数表示。
// 参数说明: 无。
// 返回：精确 ASCII 十进制文本，新增补零数量限制在固定表示阈值内。
func (d Decimal) decimalJSONText() string {
	if d.IsZero() {
		return "0"
	}
	coefficient := d.coefficientText()
	scale := d.exponent
	if scale < -decimalJSONTrailingZeros {
		return coefficient + "e+" + strconv.FormatUint(absU64(scale), 10)
	}
	digits, negative := strings.CutPrefix(coefficient, "-")
	if leadingZeros := scale - int64(len(digits)); scale > 0 && leadingZeros > decimalJSONLeadingZeros {
		// 小值只移动小数点位置，保留系数中的原尾零，并使指数差始终可表示。
		mantissa := digits[:1]
		if len(digits) > 1 {
			mantissa += "." + digits[1:]
		}
		if negative {
			mantissa = "-" + mantissa
		}
		return mantissa + "E-" + strconv.FormatInt(leadingZeros+1, 10)
	}
	return decimalPlainText(coefficient, scale)
}
