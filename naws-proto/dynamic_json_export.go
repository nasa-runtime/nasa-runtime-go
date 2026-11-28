package naws_proto

import (
	"math"
	"sort"
	"strconv"
	"strings"
	"unicode/utf16"
)

type schemaJSONMember struct {
	name  string
	value any
}

type schemaJSONFloatToken string
type schemaJSONBase64Value []byte

// ExportJSON 业务作用：依据原 schema 输出 Java 兼容 JSON，不改变计划的线协议模式。
// 参数说明：
// - value：调用期间稳定的动态值对象，包含所给字段的实际类型。
// 返回：受总字节和展开值数量约束的独立输出；未知、非法或不符合非空约束的字段整条拒绝。
func (p *SchemaPlan) ExportJSON(value SchemaObject) ([]byte, error) {
	if p == nil || p.state == nil {
		return nil, ErrSchemaPlan
	}
	limits := p.state.limits
	input := schemaValueBudget{
		values: limits.MaxValues,
		bytes:  limits.MaxMessageBytes,
		depth:  limits.MaxDepth*2 + 2,
	}
	if err := input.checkValue(value, 0); err != nil {
		return nil, err
	}
	budget := limits.MaxValues
	object, err := p.state.toJSON(value, &budget)
	if err != nil {
		return nil, err
	}
	writer := schemaJSONWriter{schemaOutput: schemaOutput{maximum: limits.MaxMessageBytes}}
	if err := writer.writeValue(object); err != nil {
		return nil, err
	}
	return writer.body, nil
}

// toJSON 业务作用：验证动态对象并选出可序列化的已声明字段，按原协议省略空引用。
// 参数说明：
// - object：当前明确的 schema 对象。
// - budget：所有展开字段共用的 JSON 转换预算。
// 返回：按名称排序的字段视图；输出正文还受后续完整字节上限约束。
func (p *compiledSchema) toJSON(object SchemaObject, budget *int) ([]schemaJSONMember, error) {
	if err := useSchemaValue(budget); err != nil {
		return nil, err
	}
	out := make([]schemaJSONMember, 0, min(len(object), len(p.fields)))
	matched := 0
	for _, field := range p.fields {
		definition := field.description
		value, exists := object[definition.Name]
		if exists {
			matched++
		} else {
			value = definition.Type.defaultValue(definition.Nullable)
		}
		if schemaValueIsNull(value) {
			if !definition.Nullable {
				return nil, ErrSchemaValue
			}
			continue
		}
		encoded, err := field.writeJSON(definition.Type, value, budget)
		if err != nil {
			return nil, err
		}
		if schemaJSONReferenceEmpty(encoded) {
			// Java 会省略空引用，若该字段要求非空，省略会使对端无法接受整个对象。
			if !definition.Nullable {
				return nil, ErrSchemaValue
			}
			continue
		}
		out = append(out, schemaJSONMember{
			name:  definition.Name,
			value: encoded,
		})
	}
	if matched != len(object) {
		return nil, ErrSchemaValue
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].name < out[j].name
	})
	return out, nil
}

// writeJSON 业务作用：按字段或成员的确切类型形成 JSON 值视图，保留整数、字节与浮点区别。
// 参数说明：
// - typ：字段当前的已编译类型。
// - value：待转换的实际动态值。
// - budget：本次对象展开预算。
// 返回：可在有界写入中消费的值；语义或字段容量不匹配时拒绝。
func (f compiledSchemaField) writeJSON(typ SchemaType, value SchemaValue, budget *int) (any, error) {
	if err := useSchemaValue(budget); err != nil {
		return nil, err
	}
	switch typ.Kind {
	case SchemaBool, SchemaI8, SchemaI16, SchemaI32, SchemaI64, SchemaChar, SchemaF32, SchemaF64:
		return schemaPrimitiveJSON(typ.Kind, value)
	case SchemaString:
		text, ok := value.(SchemaText)
		if !ok {
			return nil, ErrSchemaValue
		}
		if len(text) > f.description.MaxBytes {
			return nil, ErrLengthExceeds
		}
		return string(text), nil
	case SchemaBytes:
		body, ok := value.(SchemaBytesValue)
		if !ok {
			return nil, ErrSchemaValue
		}
		if len(body) > f.description.MaxBytes {
			return nil, ErrLengthExceeds
		}
		return body, nil
	case SchemaEnum:
		index, ok := value.(SchemaOrdinal)
		if !ok || uint32(index) >= uint32(len(typ.Variants)) {
			return nil, ErrSchemaValue
		}
		return typ.Variants[index], nil
	case SchemaMessage:
		nested, ok := value.(SchemaObject)
		if !ok {
			return nil, ErrSchemaValue
		}
		return f.nested.toJSON(nested, budget)
	case SchemaList:
		return f.writeJSONList(typ, value, budget)
	default:
		return nil, ErrSchemaValue
	}
}

// writeJSONList 业务作用：将成员按原顺序和统一预算映射到 JSON，字节成员采用 Java Base64 格式。
// 参数说明：
// - typ：集合及其固定元素类型。
// - value：原动态集合。
// - budget：各层对象共享的剩余值数。
// 返回：成员视图；超出条数、字节、空值或原类型限制时拒绝。
func (f compiledSchemaField) writeJSONList(typ SchemaType, value SchemaValue, budget *int) ([]any, error) {
	values, ok := value.(SchemaListValue)
	if !ok {
		return nil, ErrSchemaValue
	}
	if len(values) > f.description.MaxElements || len(values) > *budget {
		return nil, ErrLengthExceeds
	}
	out := make([]any, 0, len(values))
	for _, item := range values {
		if schemaValueIsNull(item) || typ.Element.Kind == SchemaBytes {
			if err := useSchemaValue(budget); err != nil {
				return nil, err
			}
			if schemaValueIsNull(item) {
				if !typ.NullableElements {
					return nil, ErrSchemaValue
				}
				out = append(out, nil)
				continue
			}
			body, ok := item.(SchemaBytesValue)
			if !ok {
				return nil, ErrSchemaValue
			}
			if len(body) > f.description.MaxBytes {
				return nil, ErrLengthExceeds
			}
			out = append(out, schemaJSONBase64Value(body))
			continue
		}
		child, err := f.writeJSON(*typ.Element, item, budget)
		if err != nil {
			return nil, err
		}
		out = append(out, child)
	}
	return out, nil
}

// schemaPrimitiveJSON 业务作用：将定宽标量写成其真实 Java JSON 表示，保护整数范围和字符有效性。
// 参数说明：
// - kind：原 schema 声明的定宽字段种类。
// - value：源动态标量。
// 返回：精确类型的 JSON 节点；不进行隐式数值转换。
func schemaPrimitiveJSON(kind SchemaKind, value SchemaValue) (any, error) {
	fixed, ok := value.(FixedValue)
	if !ok {
		return nil, ErrSchemaValue
	}
	switch kind {
	case SchemaBool:
		if fixed.kind == FixedValueBool {
			return fixed.bits == 1, nil
		}
	case SchemaI8, SchemaI16, SchemaI32, SchemaI64:
		signed := int64(fixed.bits)
		if fixed.kind == FixedValueSigned {
			if !schemaIntegerFits(kind, signed) {
				return nil, ErrVarintOverflow
			}
			return signed, nil
		}
	case SchemaChar:
		char := rune(fixed.bits)
		if fixed.kind == FixedValueChar && !utf16.IsSurrogate(char) {
			return string(char), nil
		}
	case SchemaF32:
		if fixed.kind == FixedValueF32 {
			return formatSchemaJSONFloat(float64(math.Float32frombits(uint32(fixed.bits))), 32), nil
		}
	case SchemaF64:
		if fixed.kind == FixedValueF64 {
			return formatSchemaJSONFloat(math.Float64frombits(fixed.bits), 64), nil
		}
	}
	return nil, ErrSchemaValue
}

// formatSchemaJSONFloat 业务作用：保留有限浮点的原精度，并以明确 Java 文本表达非有限数。
// 参数说明：
// - value：当前浮点的数值含义。
// - precision：原类型的位宽，决定有限值舍入所需的最短表示。
// 返回：可直接写出的有限数字词法，或作为 JSON 字符串的 NaN/Infinity。
func formatSchemaJSONFloat(value float64, precision int) any {
	switch {
	case math.IsNaN(value):
		return "NaN"
	case math.IsInf(value, 1):
		return "Infinity"
	case math.IsInf(value, -1):
		return "-Infinity"
	default:
		text := strconv.FormatFloat(value, 'g', -1, precision)
		if !strings.ContainsAny(text, ".eE") {
			text += ".0"
		}
		return schemaJSONFloatToken(text)
	}
}

// schemaJSONReferenceEmpty 业务作用：判断 Java 会省略的空引用，保持字段和集合成员的不同语义。
// 参数说明：
// - value：已经校验和转换的字段输出。
// 返回：空字符串、空字节、空集合或没有输出项的对象为 true；标量零保留。
func schemaJSONReferenceEmpty(value any) bool {
	switch typed := value.(type) {
	case string:
		return len(typed) == 0
	case SchemaBytesValue:
		return len(typed) == 0
	case []any:
		return len(typed) == 0
	case []schemaJSONMember:
		return len(typed) == 0
	default:
		return false
	}
}
