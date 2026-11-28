package naws_proto

// Encode 业务作用：按计划选定的固定模式编码完整动态业务对象。
// 参数说明：
// - object：包含精确字段且在本次调用期间保持稳定的动态对象。
// 返回：独立 JSON_BYTES 或 VARINT_TLV 业务区；未提供的模式、值不合法或超限时不返回部分正文。
func (p *SchemaPlan) Encode(object SchemaObject) ([]byte, error) {
	if p == nil || p.state == nil {
		return nil, ErrSchemaPlan
	}
	switch p.state.mode {
	case JsonBytes:
		return p.ExportJSON(object)
	case VarintTlv:
		return p.encodeTagged(object)
	default:
		return nil, &ErrUnsupported{Mode: "dynamic binary mode"}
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
	case VarintTlv:
		budget := p.state.limits.MaxValues
		return p.state.readTaggedObject(body, &budget)
	default:
		return nil, &ErrUnsupported{Mode: "dynamic binary mode"}
	}
}

// encodeTagged 业务作用：限制调用者持有的完整对象后才创建二进制输出缓冲。
// 参数说明：
// - object：准备交付的原动态对象。
// 返回：完整 VARINT_TLV 正文，并发调用不会共享写入和额度。
func (p *SchemaPlan) encodeTagged(object SchemaObject) ([]byte, error) {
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
	if err := p.state.writeTaggedObject(object, &writer, &budget); err != nil {
		return nil, err
	}
	return writer.body, nil
}
