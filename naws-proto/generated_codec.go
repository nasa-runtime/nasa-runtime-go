package naws_proto

const maxProtocolTag = uint64(1)<<61 - 1

// EncodeProtocolFields 业务作用：供标准生成方法按静态字段次序写出原二进制协议。
// 参数说明：
// - mode：VARINT_TLV、BITPACK_TLV 或 FAST_FIXED 的确切选择。
// - fields：按 tag 升序绑定到同一个源对象的静态字段，最多 64 项。
// 返回：完整业务区；布局、模式或者定宽资格不成立时不返回部分正文。
func EncodeProtocolFields(mode Mode, fields ...ProtocolField) ([]byte, error) {
	specs, width, err := staticFieldLayout(fields)
	if err != nil {
		return nil, err
	}
	if mode == FastFixed {
		if width < 0 {
			// 可空引用没有固定偏移，生成方法不允许换模式绕过此限制。
			return nil, &ErrUnsupported{Mode: "FAST_FIXED"}
		}
		body := make([]byte, width)
		offset := 0
		for _, field := range fields {
			end := offset + field.fixedWidth
			fixedWrite(body[offset:end], field.loadBits())
			offset = end
		}
		return body, nil
	}
	body, err := dispatchEncode(mode, specs)
	if body == nil && err == nil {
		// 合法零长业务区可交给区分空值与空字节的队列。
		body = []byte{}
	}
	return body, err
}

// DecodeProtocolFields 业务作用：将编译顺序、精确类型和线上的值绑定到生成方法持有的候选对象。
// 参数说明：
// - mode：本次约定的原二进制模式。
// - body：完整业务区，读取期间保持稳定。
// - fields：按 tag 升序绑定到独立、可丢弃的候选对象的字段，生成方法须在全部成功后才发布候选。
// 返回：完整候选已填充或协议错误；失败后调用方应丢弃候选。
func DecodeProtocolFields(mode Mode, body []byte, fields ...ProtocolField) error {
	specs, width, err := staticFieldLayout(fields)
	if err != nil {
		return err
	}
	if mode != FastFixed {
		return dispatchDecode(mode, specs, body)
	}
	if width < 0 {
		return &ErrUnsupported{Mode: "FAST_FIXED"}
	}
	if len(body) != width {
		// 固定字段偏移只有在完整长度匹配时成立，先拒绝不合规数据再修改候选。
		return ErrLengthExceeds
	}
	reader := newReader(body)
	for _, field := range fields {
		bits, err := reader.readBitmap(field.fixedWidth)
		if err != nil {
			return err
		}
		field.storeBits(bits)
	}
	return nil
}

// staticFieldLayout 业务作用：复核生成调用给出的绑定，确保字段排序、标签宽度与固定布局一致。
// 参数说明：
// - fields：按源结构静态定义绑定的一次性调用列表。
// 返回：可用于原生 TLV 的字段及固定字节宽度；含引用时宽度为负值。
func staticFieldLayout(fields []ProtocolField) ([]fieldSpec, int, error) {
	if len(fields) > 64 {
		return nil, 0, ErrProtocolField
	}
	specs := make([]fieldSpec, 0, len(fields))
	var previous uint64
	width := 0
	for _, field := range fields {
		spec := field.spec
		if spec.tag <= previous || spec.tag > maxProtocolTag || spec.writeVal == nil || spec.readVal == nil {
			return nil, 0, ErrProtocolField
		}
		previous = spec.tag
		specs = append(specs, spec)
		if width >= 0 && field.fixedWidth > 0 {
			width += field.fixedWidth
		} else {
			width = -1
		}
	}
	return specs, width, nil
}
