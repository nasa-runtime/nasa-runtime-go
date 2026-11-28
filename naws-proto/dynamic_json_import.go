package naws_proto

import (
	"encoding/base64"
	"encoding/json"
	"math"
	"strings"
	"unicode/utf8"
)

// ImportJSON 业务作用：按原计划将完整 JSON 绑定为动态业务对象，保留原本的线协议选择。
// 参数说明：
// - data：Java 兼容的 UTF-8 JSON 对象，调用期间须保持稳定。
// 返回：完全独立的对象，语法、预算、类型或非空字段失败时不返回部分结果。
func (p *SchemaPlan) ImportJSON(data []byte) (SchemaObject, error) {
	if p == nil || p.state == nil {
		return nil, ErrSchemaPlan
	}
	if len(data) > p.state.limits.MaxMessageBytes {
		return nil, ErrLengthExceeds
	}
	raw, err := parseSchemaJSON(data, p.state.limits)
	if err != nil {
		return nil, err
	}
	budget := p.state.limits.MaxValues
	return p.state.bindJSON(raw, &budget)
}

// bindJSON 业务作用：只绑定编译声明的字段，保留缺失的默认值、显式空值及非空约束。
// 参数说明：
// - raw：已经通过整文档结构和资源预算检查的 JSON 节点。
// - budget：本次各层对象共同使用的绑定额度。
// 返回：完整动态对象；非对象或字段不能按原类型解码时拒绝。
func (p *compiledSchema) bindJSON(raw any, budget *int) (SchemaObject, error) {
	if err := useSchemaValue(budget); err != nil {
		return nil, err
	}
	object, ok := raw.(map[string]any)
	if !ok {
		return nil, ErrSchemaValue
	}
	result := make(SchemaObject, len(p.fields))
	for _, field := range p.fields {
		definition := field.description
		input, exists := object[definition.Name]
		var value SchemaValue
		if !exists {
			value = definition.Type.defaultValue(definition.Nullable)
		} else if input != nil {
			var err error
			value, err = field.readJSON(definition.Type, input, budget)
			if err != nil {
				return nil, err
			}
		}
		if value == nil && !definition.Nullable {
			return nil, ErrSchemaValue
		}
		result[definition.Name] = value
	}
	return result, nil
}

// readJSON 业务作用：按静态字段或元素类型解释当前节点，并把嵌入对象纳入原共同预算。
// 参数说明：
// - typ：当前字段或集合元素固定类型。
// - raw：原严格 JSON 节点。
// - budget：本次所有字段及成员的绑定额度。
// 返回：保留整数精度、浮点位模式、枚举身份和正文的动态值。
func (f compiledSchemaField) readJSON(typ SchemaType, raw any, budget *int) (SchemaValue, error) {
	if err := useSchemaValue(budget); err != nil {
		return nil, err
	}
	switch typ.Kind {
	case SchemaBool, SchemaI8, SchemaI16, SchemaI32, SchemaI64, SchemaChar, SchemaF32, SchemaF64:
		return schemaJSONPrimitive(typ.Kind, raw)
	case SchemaString:
		text, ok := raw.(string)
		if !ok {
			return nil, ErrSchemaValue
		}
		if len(text) > f.description.MaxBytes {
			return nil, ErrLengthExceeds
		}
		return SchemaText(text), nil
	case SchemaBytes:
		return schemaJSONByteArray(raw, f.description.MaxBytes)
	case SchemaEnum:
		name, ok := raw.(string)
		if ok {
			for index, variant := range typ.Variants {
				if variant == name {
					return SchemaOrdinal(index), nil
				}
			}
		}
		return nil, ErrSchemaValue
	case SchemaMessage:
		return f.nested.bindJSON(raw, budget)
	case SchemaList:
		return f.readJSONList(typ, raw, budget)
	default:
		return nil, ErrSchemaValue
	}
}

// readJSONList 业务作用：按声明的成员上限及可空性保存顺序，使用集合字节成员专用的 Base64 合同。
// 参数说明：
// - typ：已编译的有界集合。
// - raw：严格解析得到的原数组。
// - budget：与对象及其它集合共享的绑定预算。
// 返回：经过成员校验的独立切片；超限、空值不允许或编码语义不符时拒绝。
func (f compiledSchemaField) readJSONList(typ SchemaType, raw any, budget *int) (SchemaValue, error) {
	values, ok := raw.([]any)
	if !ok {
		return nil, ErrSchemaValue
	}
	if len(values) > f.description.MaxElements || len(values) > *budget {
		return nil, ErrLengthExceeds
	}
	out := make(SchemaListValue, 0, len(values))
	for _, input := range values {
		if input == nil || typ.Element.Kind == SchemaBytes {
			if err := useSchemaValue(budget); err != nil {
				return nil, err
			}
			if input == nil {
				if !typ.NullableElements {
					return nil, ErrSchemaValue
				}
				out = append(out, nil)
				continue
			}
			body, err := schemaJSONBase64(input, f.description.MaxBytes)
			if err != nil {
				return nil, err
			}
			out = append(out, body)
			continue
		}
		child, err := f.readJSON(*typ.Element, input, budget)
		if err != nil {
			return nil, err
		}
		out = append(out, child)
	}
	return out, nil
}

// schemaJSONPrimitive 业务作用：从原 JSON 标量构造精确布尔、整数、UTF-16 码元或浮点位模式。
// 参数说明：
// - kind：编译声明的定宽原种类。
// - raw：没有经过隐式字符串或数值转换的当前节点。
// 返回：通过当前类型和位宽检查的原值；不匹配或浮点向窄类型溢出时拒绝。
func schemaJSONPrimitive(kind SchemaKind, raw any) (SchemaValue, error) {
	switch kind {
	case SchemaBool:
		if value, ok := raw.(bool); ok {
			return NewFixedBool(value), nil
		}
	case SchemaI8, SchemaI16, SchemaI32, SchemaI64:
		if value, ok := schemaJSONInteger(raw); ok {
			if !schemaIntegerFits(kind, value) {
				return nil, ErrVarintOverflow
			}
			return NewFixedSigned(value), nil
		}
	case SchemaChar:
		if value, ok := raw.(string); ok {
			char, size := utf8.DecodeRuneInString(value)
			if size != 0 && size == len(value) && char <= math.MaxUint16 {
				return NewFixedChar(uint16(char)), nil
			}
		}
	case SchemaF32, SchemaF64:
		value, ok := schemaJSONFloat(raw)
		if !ok {
			break
		}
		if kind == SchemaF64 {
			return NewFixedF64Bits(math.Float64bits(value)), nil
		}
		narrowed := float32(value)
		if !math.IsInf(value, 0) && math.IsInf(float64(narrowed), 0) {
			return nil, ErrSchemaValue
		}
		return NewFixedF32Bits(math.Float32bits(narrowed)), nil
	}
	return nil, ErrSchemaValue
}

// schemaJSONInteger 业务作用：只接受原 JSON 整数词法，保留负零所属的浮点语义。
// 参数说明：
// - raw：原严格 JSON 节点。
// 返回：完整 i64 及是否可以绑定到有符号字段；负零、指数和小数不参与整数转换。
func schemaJSONInteger(raw any) (int64, bool) {
	number, ok := raw.(json.Number)
	if !ok || number == "-0" {
		return 0, false
	}
	value, err := number.Int64()
	return value, err == nil
}

// schemaJSONFloat 业务作用：解释 JSON 有限数字和 Java 特殊浮点名称，保留负零和精确的类型。
// 参数说明：
// - value：原严格 JSON 节点。
// 返回：有限标量或显式 NaN/Infinity；其它文本和类型不参与数字转换。
func schemaJSONFloat(value any) (float64, bool) {
	switch typed := value.(type) {
	case json.Number:
		number, err := typed.Float64()
		return number, err == nil
	case string:
		switch typed {
		case "NaN":
			return math.Float64frombits(0x7ff8000000000000), true
		case "Infinity":
			return math.Inf(1), true
		case "-Infinity":
			return math.Inf(-1), true
		}
	}
	return 0, false
}

// schemaJSONByteArray 业务作用：还原 JSON 直接字节字段的 Java 有符号数字表示。
// 参数说明：
// - raw：原 JSON 数组节点。
// - maximum：声明中单字段的原始字节上限。
// 返回：独立字节副本；超过字节数或成员不能以 i8 表示时拒绝。
func schemaJSONByteArray(raw any, maximum int) (SchemaBytesValue, error) {
	values, ok := raw.([]any)
	if !ok {
		return nil, ErrSchemaValue
	}
	if len(values) > maximum {
		return nil, ErrLengthExceeds
	}
	out := make(SchemaBytesValue, len(values))
	for i, value := range values {
		signed, ok := schemaJSONInteger(value)
		if !ok || !schemaIntegerFits(SchemaI8, signed) {
			return nil, ErrVarintOverflow
		}
		out[i] = byte(signed)
	}
	return out, nil
}

// schemaJSONBase64 业务作用：还原 JSON 集合中的字节数组成员，拒绝非规范或超限编码。
// 参数说明：
// - raw：作为字符串交付的原集合成员。
// - maximum：单成员的原始字节上限。
// 返回：独立原始字节；长度或 Base64 语法不成立时拒绝。
func schemaJSONBase64(raw any, maximum int) (SchemaBytesValue, error) {
	text, ok := raw.(string)
	if !ok {
		return nil, ErrSchemaValue
	}
	if len(text) > base64.StdEncoding.EncodedLen(maximum) {
		return nil, ErrLengthExceeds
	}
	if strings.ContainsAny(text, "\r\n") {
		return nil, ErrSchemaValue
	}
	body, err := base64.StdEncoding.Strict().DecodeString(text)
	if err != nil {
		return nil, ErrSchemaValue
	}
	if len(body) > maximum {
		return nil, ErrLengthExceeds
	}
	return SchemaBytesValue(body), nil
}
