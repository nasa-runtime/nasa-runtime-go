package oauth

import (
	"bytes"
	"encoding/json"
	"io"
	"unicode/utf8"
)

const (
	MaxJSONDepth = 32
	MaxJSONNodes = 16384
)

type jsonState struct {
	decoder *json.Decoder
	nodes   int
}

// decodeObject 业务作用：在任何身份或密钥材料被采信前按完整预算拒绝重复名称、编码歧义和多份JSON。
// 参数说明：
// - body：调用期间不得修改的原始JSON正文。
// - limit：当前协议入口的最大字节数，扫描与标准库缓冲之前检查。
// 返回：唯一完整对象；失败不交付部分材料，不解释模板或替换孤立Unicode代理项。
func decodeObject(body []byte, limit int) (map[string]any, error) {
	if len(body) > limit {
		return nil, ErrCapacity
	}
	if !utf8.Valid(body) || !validSurrogates(body) {
		return nil, ErrDocumentInvalid
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	state := jsonState{decoder: decoder}
	value, err := state.value(0)
	if err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, ErrDocumentInvalid
	}
	object, ok := value.(map[string]any)
	if !ok {
		return nil, ErrDocumentInvalid
	}
	return object, nil
}

// value 业务作用：在分配JSON子节点前预约深度和数量，未知字段也消耗完整解析预算。
// 参数说明：
// - depth：当前节点深度，根为零。
// 返回：完整受检节点；预算、语法或任意重复名称失败都拒绝当前整份候选。
func (s *jsonState) value(depth int) (any, error) {
	if depth > MaxJSONDepth || s.nodes == MaxJSONNodes {
		return nil, ErrCapacity
	}
	s.nodes++
	token, err := s.decoder.Token()
	if err != nil {
		return nil, ErrDocumentInvalid
	}
	delimiter, container := token.(json.Delim)
	if !container {
		return token, nil
	}
	switch delimiter {
	case '{':
		result := make(map[string]any)
		for s.decoder.More() {
			keyToken, err := s.decoder.Token()
			key, valid := keyToken.(string)
			if err != nil || !valid {
				return nil, ErrDocumentInvalid
			}
			// 按解码后的原名称拒绝重复，转义不能制造多个互相覆盖的安全声明。
			if _, exists := result[key]; exists {
				return nil, ErrDocumentInvalid
			}
			value, err := s.value(depth + 1)
			if err != nil {
				return nil, err
			}
			result[key] = value
		}
		if end, err := s.decoder.Token(); err != nil || end != json.Delim('}') {
			return nil, ErrDocumentInvalid
		}
		return result, nil
	case '[':
		result := []any{}
		for s.decoder.More() {
			value, err := s.value(depth + 1)
			if err != nil {
				return nil, err
			}
			result = append(result, value)
		}
		if end, err := s.decoder.Token(); err != nil || end != json.Delim(']') {
			return nil, ErrDocumentInvalid
		}
		return result, nil
	default:
		return nil, ErrDocumentInvalid
	}
}

// validSurrogates 业务作用：保留JSON名称和密钥材料的精确Unicode身份，不允许标准库替代非法代理项。
// 参数说明：
// - body：已经通过UTF8检查且受协议字节上限约束的完整正文。
// 返回：所有UTF16转义成对时true，其它JSON语法继续由逐节点解析裁决。
func validSurrogates(body []byte) bool {
	quoted := false
	for index := 0; index < len(body); index++ {
		if body[index] == '"' {
			quoted = !quoted
			continue
		}
		if !quoted || body[index] != '\\' {
			continue
		}
		index++
		if index >= len(body) || body[index] != 'u' {
			continue
		}
		code, ok := hexQuad(body, index+1)
		if !ok || code >= 0xdc00 && code <= 0xdfff {
			return false
		}
		index += 4
		if code >= 0xd800 && code <= 0xdbff {
			if index+2 >= len(body) || body[index+1] != '\\' || body[index+2] != 'u' {
				return false
			}
			low, ok := hexQuad(body, index+3)
			if !ok || low < 0xdc00 || low > 0xdfff {
				return false
			}
			index += 6
		}
	}
	return true
}

// hexQuad 业务作用：精确读取一个Unicode转义码元，防止截断或非法十六进制被替代解码。
// 参数说明：
// - body：完整受限JSON正文。
// - offset：四位十六进制码元的起始位置。
// 返回：合法完整码元及true；越界或任意非法数字为false。
func hexQuad(body []byte, offset int) (uint16, bool) {
	if len(body)-offset < 4 {
		return 0, false
	}
	var result uint16
	for _, digit := range body[offset : offset+4] {
		result <<= 4
		switch {
		case digit >= '0' && digit <= '9':
			result += uint16(digit - '0')
		case digit >= 'a' && digit <= 'f':
			result += uint16(digit - 'a' + 10)
		case digit >= 'A' && digit <= 'F':
			result += uint16(digit - 'A' + 10)
		default:
			return 0, false
		}
	}
	return result, true
}
