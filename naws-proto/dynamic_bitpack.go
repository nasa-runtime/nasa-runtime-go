package naws_proto

// readPackedObject 业务作用：按冻结 tag 次序解释 BITPACK_TLV 的位图，拒绝不属于已声明布局的保留位。
// 参数说明：
// - body：由根或上一层字段限制的实际对象字节区。
// - budget：整个对象共享的值数额度。
// 返回：完整独立的业务对象；位图截断、保留位、缺失引用或剩余正文越过固定布局时拒绝。
func (p *compiledSchema) readPackedObject(body []byte, budget *int) (SchemaObject, error) {
	if err := useSchemaValue(budget); err != nil {
		return nil, err
	}
	reader := newReader(body)
	bitmap, err := reader.readBitmap(bitmapBytes(len(p.fields)))
	if err != nil {
		return nil, err
	}
	if len(p.fields) < 64 && bitmap>>len(p.fields) != 0 {
		// 出现在目录外的位没有字段长度合同，不能跳过它并继续解释其它正文。
		return nil, ErrBadBitmap
	}
	object := make(SchemaObject, len(p.fields))
	for i, field := range p.fields {
		if bitmap&(uint64(1)<<i) == 0 {
			continue
		}
		value, err := field.readWireValue(field.description.Type, reader, budget)
		if err != nil {
			return nil, err
		}
		object[field.description.Name] = value
	}
	if err := reader.expectEnd(); err != nil {
		return nil, err
	}
	if err := p.completeWireObject(object); err != nil {
		return nil, err
	}
	return object, nil
}
