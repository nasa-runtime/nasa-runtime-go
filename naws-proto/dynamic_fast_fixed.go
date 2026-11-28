package naws_proto

// readFixedObject 业务作用：按编译后的唯一 FAST_FIXED 字节长度和字段原宽度读取完整对象。
// 参数说明：
// - body：根对象的实际原定宽字节区。
// - budget：本对象及字段使用的共享值数额度。
// 返回：原整数和浮点位保真对象；长度错配、无效布尔或预算越界不返回部分值。
func (p *compiledSchema) readFixedObject(body []byte, budget *int) (SchemaObject, error) {
	if err := useSchemaValue(budget); err != nil {
		return nil, err
	}
	if len(body) != p.fixedSize {
		// 固定模式没有字段标识，必须先看到准确布局长度才有资格解释任一偏移。
		return nil, ErrFixedLength
	}
	if len(p.fields) > *budget {
		return nil, ErrLengthExceeds
	}
	*budget -= len(p.fields)
	object := make(SchemaObject, len(p.fields))
	offset := 0
	for _, field := range p.fields {
		kind := FixedKind(field.description.Type.Kind)
		width := kind.width()
		value, err := fixedRead(kind, body[offset:offset+width])
		if err != nil {
			return nil, ErrSchemaValue
		}
		object[field.description.Name] = value
		offset += width
	}
	return object, nil
}

// writeSchemaFixed 业务作用：在字段类型和共享额度成立后输出小端定宽原字节。
// 参数说明：
// - kind：原布局允许的定宽类型。
// - value：必须满足同一值种类和数值范围的业务标量。
// - writer：已经受整个固定对象容量保护的共享输出。
// - budget：本对象所有标量共用的额度。
// 返回：原二进制位完整写入；错误类型或窄整数不产生可交付片段。
func writeSchemaFixed(kind SchemaKind, value SchemaValue, writer *schemaBinaryWriter, budget *int) error {
	if err := useSchemaValue(budget); err != nil {
		return err
	}
	typed, ok := value.(FixedValue)
	if !ok {
		return ErrSchemaValue
	}
	target := FixedKind(kind)
	if !fixedMatches(target, typed) {
		switch kind {
		case SchemaI8, SchemaI16, SchemaI32, SchemaI64:
			if typed.kind == FixedValueSigned {
				return ErrVarintOverflow
			}
		}
		return ErrSchemaValue
	}
	var buffer [8]byte
	wire := buffer[:target.width()]
	fixedWrite(wire, typed.bits)
	return writer.writeRaw(wire)
}
