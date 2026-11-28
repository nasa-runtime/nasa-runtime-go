package naws_proto

// Encode 业务作用：按计划选定的固定模式编码完整动态业务对象。
// 参数说明：
// - object：包含精确字段且在本次调用期间保持稳定的动态对象。
// 返回：当前模式的独立业务区；值不合法或超限时不返回部分正文。
func (p *SchemaPlan) Encode(object SchemaObject) ([]byte, error) {
	if p == nil || p.state == nil {
		return nil, ErrSchemaPlan
	}
	switch p.state.mode {
	case JsonBytes:
		return p.ExportJSON(object)
	case VarintTlv, BitpackTlv, FastFixed:
		return p.encodeBinary(object)
	default:
		return nil, ErrSchemaPlan
	}
}

// Decode 业务作用：按计划选定的固定模式解释完整业务区，保持嵌套对象的模式和原字段限额。
// 参数说明：
// - body：完整业务区，调用期间稳定；返回后可安全复用。
// 返回：完全独立的动态对象，任何字段或长度不合法都拒绝。
func (p *SchemaPlan) Decode(body []byte) (SchemaObject, error) {
	if p == nil || p.state == nil {
		return nil, ErrSchemaPlan
	}
	if len(body) > p.state.limits.MaxMessageBytes {
		return nil, ErrLengthExceeds
	}
	switch p.state.mode {
	case JsonBytes:
		return p.ImportJSON(body)
	case VarintTlv, BitpackTlv, FastFixed:
		budget := p.state.limits.MaxValues
		return p.state.readBinaryObject(body, &budget)
	default:
		return nil, ErrSchemaPlan
	}
}

// encodeBinary 业务作用：限制调用者持有的完整对象后才创建二进制输出缓冲。
// 参数说明：
// - object：准备交付的原动态对象。
// 返回：完整的原二进制模式正文，并发调用不会共享写入和额度。
func (p *SchemaPlan) encodeBinary(object SchemaObject) ([]byte, error) {
	limits := p.state.limits
	input := schemaValueBudget{
		values: limits.MaxValues,
		bytes:  limits.MaxMessageBytes,
		depth:  limits.MaxDepth*2 + 2,
	}
	if err := input.checkValue(object, 0); err != nil {
		return nil, err
	}
	budget := limits.MaxValues
	writer := schemaBinaryWriter{
		schemaOutput: schemaOutput{
			body:    []byte{},
			maximum: limits.MaxMessageBytes,
		},
	}
	if err := p.state.writeBinaryObject(object, &writer, &budget); err != nil {
		return nil, err
	}
	return writer.body, nil
}

// readBinaryObject 业务作用：为根对象与嵌入对象执行同一种编译后的二进制布局。
// 参数说明：
// - body：已经由公共入口或父引用负责校验长度的原区域。
// - budget：跨整个读取的实际值数额度。
// 返回：当前布局解码的独立对象；非法位图、标签或字段类型拒绝。
func (p *compiledSchema) readBinaryObject(body []byte, budget *int) (SchemaObject, error) {
	switch p.mode {
	case BitpackTlv:
		return p.readPackedObject(body, budget)
	case FastFixed:
		return p.readFixedObject(body, budget)
	default:
		return p.readTaggedObject(body, budget)
	}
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

// writeBinaryObject 业务作用：按原 tag 次序写入二进制字段，在同一个根缓冲写入原模式的标签或位图。
// 参数说明：
// - object：当前 schema 对应的动态对象。
// - writer：完整消息或父引用配置限制的有界输出。
// - budget：完整动态数据的共享处理额度。
// 返回：完整业务区写入；未知、必填缺失、字段错型或容量错误由公开入口统一丢弃。
func (p *compiledSchema) writeBinaryObject(object SchemaObject, writer *schemaBinaryWriter, budget *int) error {
	if err := useSchemaValue(budget); err != nil {
		return err
	}
	bitmapStart, bitmapWidth := len(writer.body), 0
	var bitmap uint64
	if p.mode == BitpackTlv {
		bitmapWidth = bitmapBytes(len(p.fields))
		var zero [8]byte
		if err := writer.writeRaw(zero[:bitmapWidth]); err != nil {
			return err
		}
	}
	matched := 0
	for index, field := range p.fields {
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
		switch p.mode {
		case VarintTlv:
			key := uint64(definition.Tag)<<3 | definition.Type.wireType()
			if err := writer.writeVarint(key); err != nil {
				return err
			}
		case BitpackTlv:
			bitmap |= uint64(1) << index
		case FastFixed:
			if err := writeSchemaFixed(definition.Type.Kind, value, writer, budget); err != nil {
				return err
			}
			continue
		}
		if err := field.writeWireValue(definition.Type, value, writer, budget); err != nil {
			return err
		}
	}
	if matched != len(object) {
		return ErrSchemaValue
	}
	for i := range bitmapWidth {
		writer.body[bitmapStart+i] = byte(bitmap >> (8 * i))
	}
	return nil
}
