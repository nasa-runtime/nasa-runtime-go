package nasaga_runtime

import (
	"bytes"
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"
)

// validJSONDocument 业务作用：在协议绑定前拒绝 Unicode 替换、数值溢出和超深容器，保留原始字节。
// 参数说明：
// - data：已由入口限制字节容量的完整 JSON 文档。
// 返回：符合严格 UTF-8、Unicode scalar、有限数值和最多 127 层容器时为 true；不禁止业务重复键。
func validJSONDocument(data []byte) bool {
	if !utf8.Valid(data) || !json.Valid(data) {
		return false
	}
	depth := 0
	inString := false
	for i := 0; i < len(data); i++ {
		c := data[i]
		if c == '"' {
			inString = !inString
			continue
		}
		if inString {
			if c != '\\' {
				continue
			}
			i++
			if data[i] != 'u' {
				continue
			}
			value, _ := strconv.ParseUint(string(data[i+1:i+5]), 16, 16)
			i += 4
			if value >= 0xdc00 && value <= 0xdfff {
				return false
			}
			if value >= 0xd800 && value <= 0xdbff {
				if i+6 >= len(data) || data[i+1] != '\\' || data[i+2] != 'u' {
					return false
				}
				low, err := strconv.ParseUint(string(data[i+3:i+7]), 16, 16)
				if err != nil || low < 0xdc00 || low > 0xdfff {
					return false
				}
				i += 6
			}
			continue
		}
		switch c {
		case '{', '[':
			depth++
			if depth > 127 {
				return false
			}
		case '}', ']':
			depth--
		default:
			if c == '-' || c >= '0' && c <= '9' {
				end := i + 1
				for end < len(data) && strings.ContainsRune("0123456789+-.eE", rune(data[end])) {
					end++
				}
				value, err := strconv.ParseFloat(string(data[i:end]), 64)
				if err != nil || math.IsInf(value, 0) || math.IsNaN(value) {
					return false
				}
				i = end - 1
			}
		}
	}
	return true
}

// protocolObject 业务作用：在覆盖字段之前裁决协议字段集合和唯一性，不应用宽松结构体绑定。
// 参数说明：
// - encoded：已通过完整 JSON 文档校验的协议对象。
// - allowed：允许的精确字段名称，不做大小写折叠；nil 允许原始明细对象的任意唯一字段。
// 返回：独立原始字段集合；根类型、未知字段或重复字段非法时拒绝。
func protocolObject(encoded []byte, allowed []string) (map[string]json.RawMessage, error) {
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	token, err := decoder.Token()
	if err != nil || token != json.Delim('{') {
		return nil, ErrPayload
	}
	result := make(map[string]json.RawMessage, len(allowed))
	for decoder.More() {
		token, err := decoder.Token()
		name, ok := token.(string)
		if err != nil || !ok {
			return nil, ErrPayload
		}
		known := allowed == nil
		for _, field := range allowed {
			known = known || field == name
		}
		if _, exists := result[name]; exists || !known {
			return nil, ErrPayload
		}
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return nil, ErrPayload
		}
		result[name] = value
	}
	token, err = decoder.Token()
	if err != nil || token != json.Delim('}') {
		return nil, ErrPayload
	}
	return result, nil
}

// protocolString 业务作用：区分协议字符串与 null/缺失，防止隐式空字符串改变身份。
// 参数说明：
// - raw：已完成文档校验的字段值。
// 返回：合法字符串的值；其它 JSON 类型和缺失均拒绝。
func protocolString(raw []byte) (string, error) {
	value := bytes.TrimSpace(raw)
	if len(value) == 0 || value[0] != '"' {
		return "", ErrPayload
	}
	var text string
	if err := json.Unmarshal(value, &text); err != nil {
		return "", ErrPayload
	}
	return text, nil
}
