package naopenapi

import (
	"encoding/json"
	"io"
	"math"
	"strconv"
	"strings"
)

// parseSchema 业务作用：把有界显式JSON解析为独立树，只接纳对象或布尔schema，不从外部解析引用。
// 参数说明：
// - text：已计入整批输入的原schema文本。
// 返回：完整私有树；非法JSON、孤立surrogate、非有限数字、根类型或累计节点/深度失败拒绝，不校验关键字语义。
func (g *generator) parseSchema(text string) (any, error) {
	if len(text) > MaxSchemaBytes || !validSurrogates(text) {
		return nil, ErrSchema
	}
	decoder := json.NewDecoder(strings.NewReader(text))
	decoder.UseNumber()
	value, err := g.schemaValue(decoder, 0)
	if err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, ErrSchema
	}
	switch value.(type) {
	case bool, map[string]any:
		return value, nil
	default:
		return nil, ErrSchema
	}
}

// schemaValue 业务作用：在每个节点及对象键读取前预约累计工作，深宽schema和重复键不能绕过解析额度。
// 参数说明：
// - decoder：本份受限原JSON的token解码器，不接入任意宿主Reader。
// - depth：根为零的本次节点深度。
// 返回：完整节点；对象重复键按原合同后值覆盖，但所有被覆盖内容仍计入工作，任何失败不保留部分文档。
func (g *generator) schemaValue(decoder *json.Decoder, depth int) (any, error) {
	if depth > g.limits.MaxSchemaDepth || g.values >= g.limits.MaxSchemaValues {
		return nil, ErrCapacity
	}
	g.values++
	token, err := decoder.Token()
	if err != nil {
		return nil, ErrSchema
	}
	if delimiter, ok := token.(json.Delim); ok {
		switch delimiter {
		case '{':
			value := make(map[string]any)
			for decoder.More() {
				if g.values >= g.limits.MaxSchemaValues {
					return nil, ErrCapacity
				}
				g.values++
				key, err := decoder.Token()
				name, ok := key.(string)
				if err != nil || !ok {
					return nil, ErrSchema
				}
				child, err := g.schemaValue(decoder, depth+1)
				if err != nil {
					return nil, err
				}
				value[name] = child
			}
			if end, err := decoder.Token(); err != nil || end != json.Delim('}') {
				return nil, ErrSchema
			}
			return value, nil
		case '[':
			value := make([]any, 0)
			for decoder.More() {
				child, err := g.schemaValue(decoder, depth+1)
				if err != nil {
					return nil, err
				}
				value = append(value, child)
			}
			if end, err := decoder.Token(); err != nil || end != json.Delim(']') {
				return nil, ErrSchema
			}
			return value, nil
		default:
			return nil, ErrSchema
		}
	}
	if number, ok := token.(json.Number); ok {
		return schemaNumber(number)
	}
	return token, nil
}

// schemaNumber 业务作用：保留JSON整数的完整64位范围及浮点种类，避免用float64把不同schema声明误合并。
// 参数说明：
// - number：标准JSON词法已验证的原数字。
// 返回：规范数字文本；整数与浮点不隐式等同，有限浮点等价表示统一，溢出非有限数拒绝。
func schemaNumber(number json.Number) (json.Number, error) {
	text := string(number)
	if !strings.ContainsAny(text, ".eE") && text != "-0" {
		if strings.HasPrefix(text, "-") {
			value, err := strconv.ParseInt(text, 10, 64)
			if err == nil {
				return json.Number(strconv.FormatInt(value, 10)), nil
			}
		} else {
			value, err := strconv.ParseUint(text, 10, 64)
			if err == nil {
				return json.Number(strconv.FormatUint(value, 10)), nil
			}
		}
	}
	value, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsInf(value, 0) || math.IsNaN(value) {
		return "", ErrSchema
	}
	if value == 0 {
		return json.Number("0.0"), nil
	}
	canonical := strconv.FormatFloat(value, 'g', -1, 64)
	if !strings.ContainsAny(canonical, ".eE") {
		canonical += ".0"
	}
	return json.Number(canonical), nil
}

// validSurrogates 业务作用：禁止标准库把孤立UTF16码元替换后登记schema，保持显式业务字符串不被悄悄改写。
// 参数说明：
// - text：已限定大小且有效UTF8的原JSON。
// 返回：所有字符串中的UTF16转义完整成对时true；其它JSON词法继续由标准解码器裁决。
func validSurrogates(text string) bool {
	quoted := false
	for index := 0; index < len(text); index++ {
		if text[index] == '"' {
			quoted = !quoted
			continue
		}
		if !quoted || text[index] != '\\' {
			continue
		}
		index++
		if index >= len(text) {
			return false
		}
		if text[index] != 'u' {
			continue
		}
		if index+4 >= len(text) {
			return false
		}
		unit, err := strconv.ParseUint(text[index+1:index+5], 16, 16)
		if err != nil {
			return false
		}
		index += 4
		if unit >= 0xdc00 && unit <= 0xdfff {
			return false
		}
		if unit < 0xd800 || unit > 0xdbff {
			continue
		}
		if index+6 >= len(text) || text[index+1] != '\\' || text[index+2] != 'u' {
			return false
		}
		low, err := strconv.ParseUint(text[index+3:index+7], 16, 16)
		if err != nil || low < 0xdc00 || low > 0xdfff {
			return false
		}
		index += 6
	}
	return !quoted
}
