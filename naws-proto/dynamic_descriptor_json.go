package naws_proto

import (
	"encoding/json"
	"math"
	"slices"
	"strconv"
)

// ParseSchemaDescriptorJSON 业务作用：从严格 JSON 读取单个可移交编译器的对象描述，展开由协议定义的缺省字段额度。
// 参数说明：
// - data：完整对象描述的 UTF-8 字节，调用期间保持稳定。
// 返回：独立描述；重复、未知、类型不匹配或文档超限时拒绝，引用及模式由 CompileSchemaPlan 继续裁决。
func ParseSchemaDescriptorJSON(data []byte) (SchemaDescriptor, error) {
	raw, err := parseSchemaDefinitions(data)
	if err != nil {
		return SchemaDescriptor{}, err
	}
	return schemaDescriptorFromJSON(raw)
}

// ParseSchemaCatalogJSON 业务作用：为原声明名称同时解析一组封闭 schema，保持目录边界、原顺序字段和引用定义。
// 参数说明：
// - data：以 schema 名称作为对象键的完整本地 JSON 文档。
// 返回：独立且完全解析的描述目录；有歧义或超限时不交付部分目录。
func ParseSchemaCatalogJSON(data []byte) (map[string]SchemaDescriptor, error) {
	raw, err := parseSchemaDefinitions(data)
	if err != nil {
		return nil, err
	}
	values, ok := raw.(map[string]any)
	if !ok {
		return nil, ErrSchemaPlan
	}
	if len(values) > 1024 {
		return nil, ErrLengthExceeds
	}
	result := make(map[string]SchemaDescriptor, len(values))
	for name, value := range values {
		descriptor, err := schemaDescriptorFromJSON(value)
		if err != nil {
			return nil, err
		}
		result[name] = descriptor
	}
	return result, nil
}

// parseSchemaDefinitions 业务作用：在绑定描述属性之前限制文档规模，并拒绝重复键和有歧义的字符。
// 参数说明：
// - data：单个对象或封闭描述目录的完整文档。
// 返回：保留原标量种类的唯一键节点；超过描述文档的字节或结构预算则拒绝。
func parseSchemaDefinitions(data []byte) (any, error) {
	if len(data) > 64<<20 {
		return nil, ErrLengthExceeds
	}
	limits := SchemaLimits{
		MaxDepth:  4,
		MaxValues: 1_000_000,
	}
	return parseSchemaJSON(data, limits)
}

// schemaDescriptorFromJSON 业务作用：按精确 JSON 属性构建单对象描述，不将未知元数据当成可忽略的业务字段。
// 参数说明：
// - value：当前严格解析的描述节点。
// 返回：明确的 schemaId、按原顺序的字段列表及其全部预算；缺项、错误类型或容量超限时拒绝。
func schemaDescriptorFromJSON(value any) (SchemaDescriptor, error) {
	object, ok := value.(map[string]any)
	if !ok || len(object) != 2 {
		return SchemaDescriptor{}, ErrSchemaPlan
	}
	id, hasID := object["schemaId"].(string)
	fields, hasFields := object["fields"].([]any)
	if !hasID || !hasFields {
		return SchemaDescriptor{}, ErrSchemaPlan
	}
	if len(fields) > 256 {
		return SchemaDescriptor{}, ErrLengthExceeds
	}
	result := SchemaDescriptor{
		SchemaID: id,
		Fields:   make([]FieldDescriptor, 0, len(fields)),
	}
	for _, value := range fields {
		field, err := schemaFieldFromJSON(value)
		if err != nil {
			return SchemaDescriptor{}, err
		}
		result.Fields = append(result.Fields, field)
	}
	return result, nil
}

// schemaFieldFromJSON 业务作用：将字段标签、类型和可选资源元数据绑定到封闭声明结构。
// 参数说明：
// - value：完整的单字段严格 JSON 节点。
// 返回：原字段原值，只有确实省略的属性才继承非空、64 KiB 字节和 1024 元素的缺省规则。
func schemaFieldFromJSON(value any) (FieldDescriptor, error) {
	object, ok := schemaJSONObject(value, "tag", "name", "type", "nullable", "maxBytes", "maxElements")
	if !ok {
		return FieldDescriptor{}, ErrSchemaPlan
	}
	tag, validTag := schemaDescriptorUnsigned(object["tag"], math.MaxUint32)
	name, validName := object["name"].(string)
	if !validTag || !validName {
		return FieldDescriptor{}, ErrSchemaPlan
	}
	typ, err := schemaTypeFromJSON(object["type"])
	if err != nil {
		return FieldDescriptor{}, err
	}
	result := DefaultSchemaField(uint32(tag), name, typ)
	if nullable, exists := object["nullable"]; exists {
		if result.Nullable, ok = nullable.(bool); !ok {
			return FieldDescriptor{}, ErrSchemaPlan
		}
	}
	for key, target := range map[string]*int{
		"maxBytes":    &result.MaxBytes,
		"maxElements": &result.MaxElements,
	} {
		if value, exists := object[key]; exists {
			number, ok := schemaDescriptorUnsigned(value, math.MaxInt)
			if !ok {
				return FieldDescriptor{}, ErrSchemaPlan
			}
			*target = int(number)
		}
	}
	return result, nil
}

// schemaTypeFromJSON 业务作用：根据静态 kind 的封闭属性集合解析标量、枚举、引用及元素描述。
// 参数说明：
// - value：通过全局长度和深度检查的类型节点。
// 返回：声明的确切类型，未知属性、错形状、未知 kind 和超额候选拒绝。
func schemaTypeFromJSON(value any) (SchemaType, error) {
	object, ok := value.(map[string]any)
	if !ok {
		return SchemaType{}, ErrSchemaPlan
	}
	kind, ok := object["kind"].(string)
	if !ok {
		return SchemaType{}, ErrSchemaPlan
	}
	result := SchemaType{Kind: SchemaKind(kind)}
	switch result.Kind {
	case SchemaEnum:
		values, ok := object["variants"].([]any)
		if !ok || len(object) != 2 {
			return SchemaType{}, ErrSchemaPlan
		}
		if len(values) > 1024 {
			return SchemaType{}, ErrLengthExceeds
		}
		result.Variants = make([]string, 0, len(values))
		for _, value := range values {
			name, ok := value.(string)
			if !ok {
				return SchemaType{}, ErrSchemaPlan
			}
			result.Variants = append(result.Variants, name)
		}
	case SchemaMessage:
		if result.SchemaRef, ok = object["schemaRef"].(string); !ok || len(object) != 2 {
			return SchemaType{}, ErrSchemaPlan
		}
	case SchemaList:
		if _, ok := schemaJSONObject(object, "kind", "element", "nullableElements"); !ok {
			return SchemaType{}, ErrSchemaPlan
		}
		element, err := schemaTypeFromJSON(object["element"])
		if err != nil {
			return SchemaType{}, err
		}
		result.Element = &element
		if nullable, exists := object["nullableElements"]; exists {
			if result.NullableElements, ok = nullable.(bool); !ok {
				return SchemaType{}, ErrSchemaPlan
			}
		}
	default:
		if len(object) != 1 || result.Kind != SchemaString && result.Kind != SchemaBytes && FixedKind(result.Kind).width() == 0 {
			return SchemaType{}, ErrSchemaPlan
		}
	}
	return result, nil
}

// schemaJSONObject 业务作用：在描述解释前拒绝任意扩展属性，保持字段和类型名的原拼写。
// 参数说明：
// - value：当前声明节点。
// - keys：该节点固定允许的全部属性，必填资格由调用者核对。
// 返回：无未知属性的映射及是否成立。
func schemaJSONObject(value any, keys ...string) (map[string]any, bool) {
	object, ok := value.(map[string]any)
	if !ok || len(object) > len(keys) {
		return nil, false
	}
	for key := range object {
		if !slices.Contains(keys, key) {
			return nil, false
		}
	}
	return object, true
}

// schemaDescriptorUnsigned 业务作用：在原词法上读取无符号元数据，阻止指数、小数或溢出改变声明。
// 参数说明：
// - value：JSON 中的原数字节点。
// - maximum：当前字段在 Go 计划表示中可安全承载的上限。
// 返回：原整数及是否通过词法和宽度检查。
func schemaDescriptorUnsigned(value any, maximum uint64) (uint64, bool) {
	number, ok := value.(json.Number)
	if !ok {
		return 0, false
	}
	result, err := strconv.ParseUint(string(number), 10, 64)
	return result, err == nil && result <= maximum
}
