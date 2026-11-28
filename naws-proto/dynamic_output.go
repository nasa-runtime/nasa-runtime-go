package naws_proto

type schemaOutput struct {
	body    []byte
	maximum int
}

// reserve 业务作用：在实际编码前验证剩余字节并限制新缓冲的分配。
// 参数说明：
// - size：下一段要写入的完整字节数。
// 返回：空间可用时成功；超限不为该段扩大缓冲。
func (w *schemaOutput) reserve(size int) error {
	if size > w.maximum-len(w.body) {
		return ErrLengthExceeds
	}
	required := len(w.body) + size
	if required > cap(w.body) {
		// 按当前容量上限扩容，不为接近限制的写入预留额外输出空间。
		next := make([]byte, len(w.body), min(w.maximum, max(required, 2*cap(w.body))))
		copy(next, w.body)
		w.body = next
	}
	return nil
}
