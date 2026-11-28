package naws_proto

type schemaBinaryWriter struct {
	schemaOutput
}

// writeRaw 业务作用：将已经确认的二进制内容添加到共享有界输出。
// 参数说明：
// - bytes：调用期间稳定的原业务区或原生标量。
// 返回：完整内容成功写入或容量拒绝。
func (w *schemaBinaryWriter) writeRaw(bytes []byte) error {
	if err := w.reserve(len(bytes)); err != nil {
		return err
	}
	w.body = append(w.body, bytes...)
	return nil
}

// writeText 业务作用：将经过动态值检查的 UTF-8 正文写入线协议。
// 参数说明：
// - text：稳定且合法的原字符串。
// 返回：完整原字节写入或容量拒绝。
func (w *schemaBinaryWriter) writeText(text string) error {
	if err := w.reserve(len(text)); err != nil {
		return err
	}
	w.body = append(w.body, text...)
	return nil
}

// writeVarint 业务作用：复用原生协议的无符号变长格式，先得到实际长度再预约输出。
// 参数说明：
// - value：标签、长度、索引或已经转换的数值。
// 返回：完整 varint 追加或容量拒绝。
func (w *schemaBinaryWriter) writeVarint(value uint64) error {
	var scratch [10]byte
	return w.writeRaw(writeVarint(scratch[:0], value))
}

// writeRegion 业务作用：将引用值或集合成员按其实际长度封装，在同一缓冲内同时执行内外容量检查。
// 参数说明：
// - maximum：该引用内容的独立字节限额。
// - allowEmpty：当前引用是否允许零内容。
// - content：只向当前有界输出写入该引用正文的实际编码。
// 返回：长度及正文完整写入；任一失败向上撤销整条编码的交付。
func (w *schemaBinaryWriter) writeRegion(maximum int, allowEmpty bool, content func() error) error {
	start, enclosing := len(w.body), w.maximum
	// 嵌入字段不能先分配大块内容再发现超限，临时缩小共享缓冲的实际写入范围。
	w.maximum = min(enclosing, start+maximum)
	err := content()
	w.maximum = enclosing
	if err != nil {
		return err
	}
	size := len(w.body) - start
	if size == 0 && !allowEmpty {
		return ErrSchemaValue
	}
	var scratch [10]byte
	prefix := writeVarint(scratch[:0], uint64(size))
	if err := w.reserve(len(prefix)); err != nil {
		return err
	}
	w.body = w.body[:len(w.body)+len(prefix)]
	copy(w.body[start+len(prefix):], w.body[start:start+size])
	copy(w.body[start:], prefix)
	return nil
}
