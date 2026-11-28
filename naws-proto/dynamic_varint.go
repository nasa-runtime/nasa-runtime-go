package naws_proto

import (
	"cmp"
	"math"
	"slices"
)

// readTaggedObject 业务作用：从完整 VARINT_TLV 区按原 tag 还原动态对象，限定未知标签的兼容范围。
// 参数说明：
// - body：父调用已核对实际字节和全局消息额度的区域。
// - budget：整个嵌套对象共用的值预算。
// 返回：完整对象，重复已知 tag、非法线类型和缺失必需引用拒绝。
func (p *compiledSchema) readTaggedObject(body []byte, budget *int) (SchemaObject, error) {
	if err := useSchemaValue(budget); err != nil {
		return nil, err
	}
	reader := newReader(body)
	object := make(SchemaObject, len(p.fields))
	for reader.remaining() > 0 {
		key, err := reader.readVarint()
		if err != nil {
			return nil, err
		}
		tag, wire := key>>3, key&7
		if tag > math.MaxUint32 {
			return nil, ErrVarintOverflow
		}
		if tag == 0 || tag > math.MaxInt32 {
			return nil, ErrSchemaValue
		}
		index, known := slices.BinarySearchFunc(p.fields, uint32(tag), func(field compiledSchemaField, key uint32) int {
			return cmp.Compare(field.description.Tag, key)
		})
		if !known {
			if err := reader.skipValue(wire); err != nil {
				return nil, err
			}
			continue
		}
		field := p.fields[index]
		name, typ := field.description.Name, field.description.Type
		if _, repeated := object[name]; repeated {
			return nil, ErrSchemaValue
		}
		if err := checkWT(tag, typ.wireType(), wire); err != nil {
			return nil, err
		}
		value, err := field.readWireValue(typ, reader, budget)
		if err != nil {
			return nil, err
		}
		object[name] = value
	}
	if err := p.completeWireObject(object); err != nil {
		return nil, err
	}
	return object, nil
}

// completeWireObject 业务作用：在字节读取成功后补齐原 schema 的缺省字段并核对非空承诺。
// 参数说明：
// - object：由已知线上字段填充的私有对象。
// 返回：原语义的完整对象或必填引用缺失错误，失败时调用者不交付对象。
func (p *compiledSchema) completeWireObject(object SchemaObject) error {
	for _, field := range p.fields {
		definition := field.description
		if _, found := object[definition.Name]; !found {
			value := definition.Type.defaultValue(definition.Nullable)
			if value == nil && !definition.Nullable {
				return ErrSchemaValue
			}
			object[definition.Name] = value
		}
	}
	return nil
}

// writeTaggedObject 业务作用：按已冻结的 tag 次序输出 VARINT_TLV，维持嵌入对象的相同模式和共享额度。
// 参数说明：
// - object：当前 schema 对应的动态对象。
// - writer：完整消息或父引用配置限制的有界输出。
// - budget：完整动态数据的共享处理额度。
// 返回：完整业务区写入；未知、必填缺失、字段错型或容量错误由公开入口统一丢弃。
func (p *compiledSchema) writeTaggedObject(object SchemaObject, writer *schemaBinaryWriter, budget *int) error {
	if err := useSchemaValue(budget); err != nil {
		return err
	}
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
				return ErrSchemaValue
			}
			continue
		}
		key := uint64(definition.Tag)<<3 | definition.Type.wireType()
		if err := writer.writeVarint(key); err != nil {
			return err
		}
		if err := field.writeWireValue(definition.Type, value, writer, budget); err != nil {
			return err
		}
	}
	if matched != len(object) {
		return ErrSchemaValue
	}
	return nil
}
