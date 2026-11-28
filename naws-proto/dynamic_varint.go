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
