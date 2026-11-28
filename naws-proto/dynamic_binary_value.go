package naws_proto

import "slices"

// readWireValue 业务作用：读取单个按原字段长度或定宽规则表达的值并扣除共享额度。
// 参数说明：
// - typ：当前字段或元素的静态类型。
// - reader：承载完整父区的原有界游标。
// - budget：整个对象使用的值预算。
// 返回：已校验的独立值；长度、类型或窄化错误拒绝当前对象。
func (f compiledSchemaField) readWireValue(typ SchemaType, reader *reader, budget *int) (SchemaValue, error) {
	if err := useSchemaValue(budget); err != nil {
		return nil, err
	}
	if typ.wireType() != wtLen {
		return readTLVScalar(typ, reader)
	}
	body, err := f.readWireRegion(reader)
	if err != nil {
		return nil, err
	}
	return f.readWireContent(typ, body, budget)
}

// readWireRegion 业务作用：先核对实际剩余和字段额度，再取得长度分隔的原区域。
// 参数说明：
// - reader：由父字段或根对象长度保护的原游标。
// 返回：本次调用内部使用的已校验区域；超长的外部声明不会用于分配。
func (f compiledSchemaField) readWireRegion(reader *reader) ([]byte, error) {
	size, err := reader.readLen()
	if err != nil {
		return nil, err
	}
	if size > f.description.MaxBytes {
		return nil, ErrLengthExceeds
	}
	return reader.take(size)
}

// readWireContent 业务作用：解释已经限定长度的引用内容，嵌入对象沿用其原编译模式。
// 参数说明：
// - typ：当前引用字段或引用元素的类型。
// - bytes：原受检引用区域。
// - budget：嵌入与父对象共享的展开额度。
// 返回：拥有独立内容的动态值，外部可在返回后复用原输入。
func (f compiledSchemaField) readWireContent(typ SchemaType, bytes []byte, budget *int) (SchemaValue, error) {
	switch typ.Kind {
	case SchemaString:
		if !validUTF8(bytes) {
			return nil, ErrUtf8
		}
		return SchemaText(string(bytes)), nil
	case SchemaBytes:
		return SchemaBytesValue(slices.Clone(bytes)), nil
	case SchemaMessage:
		return f.nested.readBinaryObject(bytes, budget)
	case SchemaList:
		return f.readWireList(typ, bytes, budget)
	default:
		return nil, ErrSchemaValue
	}
}

// readWireList 业务作用：检查计数可以由实际长度前缀和剩余资源支撑，保留零长度成员的空值语义。
// 参数说明：
// - typ：已编译的原集合类型。
// - bytes：父字段限定的完整列表内容。
// - budget：当前动态值总额度。
// 返回：原顺序的所有成员；计数、长度、可空性或尾随字节错误时整条拒绝。
func (f compiledSchemaField) readWireList(typ SchemaType, bytes []byte, budget *int) (SchemaValue, error) {
	list := newReader(bytes)
	count, err := list.readVarint()
	if err != nil {
		return nil, err
	}
	if count > uint64(f.description.MaxElements) || count > uint64(list.remaining()) || count > uint64(*budget) {
		return nil, ErrLengthExceeds
	}
	result := make(SchemaListValue, 0, int(count))
	element := *typ.Element
	for range count {
		body, err := f.readWireRegion(list)
		if err != nil {
			return nil, err
		}
		var value SchemaValue
		if len(body) == 0 || element.wireType() == wtLen {
			if err := useSchemaValue(budget); err != nil {
				return nil, err
			}
			if len(body) == 0 {
				if !typ.NullableElements {
					return nil, ErrSchemaValue
				}
			} else {
				value, err = f.readWireContent(element, body, budget)
			}
		} else {
			member := newReader(body)
			value, err = f.readWireValue(element, member, budget)
			if err == nil {
				err = member.expectEnd()
			}
		}
		if err != nil {
			return nil, err
		}
		result = append(result, value)
	}
	if err := list.expectEnd(); err != nil {
		return nil, err
	}
	return result, nil
}

// writeWireValue 业务作用：将编译字段与原动态值匹配后写入有界业务区。
// 参数说明：
// - typ：字段或元素的确切类型。
// - value：本次有业务含义的原动态值。
// - out：同一根消息的共享输出。
// - budget：所有已展开值共用的额度。
// 返回：完整字段写入成功；非法及超限不形成可交付部分正文。
func (f compiledSchemaField) writeWireValue(typ SchemaType, value SchemaValue, out *schemaBinaryWriter, budget *int) error {
	if err := useSchemaValue(budget); err != nil {
		return err
	}
	if typ.wireType() != wtLen {
		return writeTLVScalar(typ, value, out)
	}
	return out.writeRegion(f.description.MaxBytes, true, func() error {
		return f.writeWireContent(typ, value, out, budget)
	})
}

// writeWireContent 业务作用：编码引用的原始业务区，父级负责恰好一次长度封装。
// 参数说明：
// - typ：嵌入对象、字节、字符串或集合类型。
// - value：与当前引用匹配的原动态值。
// - out：已经受父字段额外容量限制的输出。
// - budget：嵌套操作共用的值预算。
// 返回：完整引用内容或固定类型、额度错误。
func (f compiledSchemaField) writeWireContent(typ SchemaType, value SchemaValue, out *schemaBinaryWriter, budget *int) error {
	switch typ.Kind {
	case SchemaString:
		if text, ok := value.(SchemaText); ok {
			return out.writeText(string(text))
		}
	case SchemaBytes:
		if bytes, ok := value.(SchemaBytesValue); ok {
			return out.writeRaw(bytes)
		}
	case SchemaMessage:
		if child, ok := value.(SchemaObject); ok {
			return f.nested.writeBinaryObject(child, out, budget)
		}
	case SchemaList:
		if values, ok := value.(SchemaListValue); ok {
			return f.writeWireList(typ, values, out, budget)
		}
	}
	return ErrSchemaValue
}

// writeWireList 业务作用：为有序成员分别写出长度与类型内容，使用一个列表容量和原对象额度。
// 参数说明：
// - typ：已编译的原集合及其空成员策略。
// - values：调用方原始成员列表。
// - out：由字段容量保护的当前输出。
// - budget：跨嵌套元素的总资源额度。
// 返回：完整集合或超限错误；非空成员类型遇到会解码为空的内容时拒绝。
func (f compiledSchemaField) writeWireList(typ SchemaType, values SchemaListValue, out *schemaBinaryWriter, budget *int) error {
	if len(values) > f.description.MaxElements || len(values) > *budget {
		return ErrLengthExceeds
	}
	if err := out.writeVarint(uint64(len(values))); err != nil {
		return err
	}
	element := *typ.Element
	for _, value := range values {
		if err := out.writeRegion(f.description.MaxBytes, typ.NullableElements, func() error {
			null := schemaValueIsNull(value)
			if null || element.wireType() == wtLen {
				if err := useSchemaValue(budget); err != nil {
					return err
				}
				if null {
					return nil
				}
				return f.writeWireContent(element, value, out, budget)
			}
			return f.writeWireValue(element, value, out, budget)
		}); err != nil {
			return err
		}
	}
	return nil
}
