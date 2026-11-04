// ============================================================================
// ws/proto/io.go —— wire 编解码原语：varint / zigzag / writer / reader。
//
// 逐字节对齐 Rust ws-proto/src/io.rs（其本身对齐 Java com.nasa.common.nabase.ProtocolBytes）。
// 解码端按"攻击者输入"设防：varint ≤ 10 字节、声明长度/count 不超剩余字节、收尾不允许 trailing。
// ============================================================================

package naws_proto

import "unicode/utf8"

// wire type（占 tag byte 低 3 位，与 protobuf 同）：本项目 schema 只用到 VARINT / LEN。
const (
	wtVarint uint64 = 0 // 变长整型（varint，含 zigzag 后的有符号整数与裸 bool）
	wtLen    uint64 = 2 // 长度前缀（length-delimited）：string / byte[] / string[]
)

// 防内存放大的安全上限（对照 Rust MAX_ARRAY_ELEMS / MAX_STR_LEN / MAX_BYTES_LEN）。
const (
	// maxArrayElems 单个数组（events/uids/routers/excludes 等）最大元素数。
	maxArrayElems uint64 = 1 << 16
	// maxStrLen 单个字符串字段最大长度（16 MiB，默认 max_frame）。
	maxStrLen = 16 * 1024 * 1024
	// maxBytesLen 单个 byte[] 字段最大长度（16 MiB）。
	maxBytesLen = 16 * 1024 * 1024
)

// checkWT 校验已知 tag 的 wire type。VARINT_TLV 解码用。对照 Rust check_wt。
func checkWT(tag, expected, actual uint64) error {
	if expected != actual {
		return &WireTypeMismatchError{Tag: tag, Expected: expected, Actual: actual}
	}
	return nil
}

/* ============================== zigzag（附录 A.2）============================== */

// zigzagEnc 有符号整型 → 无符号 varint 友好编码：(v<<1) ^ (v>>63)。
// Go 的 int64 算术移位 v>>63 对负数得 -1（全 1），与 Rust/Java 一致；
// 强转 uint64 才得到无符号结果（位模式不变）。例：0→0, -1→1, 1→2, -2→3, 2→4。
func zigzagEnc(v int64) uint64 {
	return uint64((v << 1) ^ (v >> 63))
}

// zigzagDec 无符号 varint → 有符号整型：(v>>1) ^ -(v&1)。
// 逻辑右移取数值位，^ -(最低位) 还原符号。对照 Rust zigzag_dec。
func zigzagDec(v uint64) int64 {
	return int64(v>>1) ^ -int64(v&1)
}

// writeVarint 往 buf 追加一个无符号 varint（LEB128，小端 7 位分组、高位为续位）。
// 每字节低 7 位是数据，最高位（0x80）为 1 表示后面还有字节。对照 Rust write_varint。
func writeVarint(buf []byte, v uint64) []byte {
	// while v 高位（除最低 7 位外）非零：写一字节并置续位 0x80，再右移 7。
	for v&^uint64(0x7f) != 0 {
		buf = append(buf, byte((v&0x7f)|0x80))
		v >>= 7
	}
	buf = append(buf, byte(v)) // 末字节高位为 0
	return buf
}

/* ============================== writer ============================== */

// writer 累积输出字节。对照 Rust Writer。
type writer struct {
	buf []byte
}

// key 写 VARINT_TLV 字段头：varint(tag<<3 | wiretype)。对照 Rust Writer::key。
func (w *writer) key(tag, wt uint64) {
	w.buf = writeVarint(w.buf, (tag<<3)|wt)
}

// bitmap 写 BITPACK 头部 bitmap，k 字节小端（第 i 字节是 bm 的第 i*8..i*8+8 位）。
// 对照 Rust Writer::bitmap。
func (w *writer) bitmap(bm uint64, k int) {
	for i := 0; i < k; i++ {
		w.buf = append(w.buf, byte(bm>>(uint(i)*8)))
	}
}

// lenDelim 写 LENGTH_DELIMITED：varint(len) + payload。对照 Rust Writer::len_delim。
func (w *writer) lenDelim(payload []byte) {
	w.buf = writeVarint(w.buf, uint64(len(payload)))
	w.buf = append(w.buf, payload...)
}

// valI64 写有符号整型值（zigzag + varint）：long / int / short / byte 共用。
func (w *writer) valI64(v int64) {
	w.buf = writeVarint(w.buf, zigzagEnc(v))
}

// valBool 写 bool 值（裸 varint 0/1，**不 zigzag**）。对照 Rust Writer::val_bool。
func (w *writer) valBool(b bool) {
	var v uint64
	if b {
		v = 1
	}
	w.buf = writeVarint(w.buf, v)
}

// valStr 写字符串（UTF-8 字节，LD）。
func (w *writer) valStr(s string) {
	w.lenDelim([]byte(s))
}

// valBytes 写 byte[]（LD）。
func (w *writer) valBytes(b []byte) {
	w.lenDelim(b)
}

// valStrArray 写 String[]（LD）：内部 [count][每元素 len+bytes]，nil 元素 → len 0。
// 对照 Rust Writer::val_str_array。注意：内层先在独立 buf 累积，再整体 lenDelim 包一层外层长度。
func (w *writer) valStrArray(arr []*string) {
	var inner []byte
	inner = writeVarint(inner, uint64(len(arr)))
	for _, e := range arr {
		if e == nil {
			inner = writeVarint(inner, 0) // null 元素 → len 0
		} else {
			s := []byte(*e)
			inner = writeVarint(inner, uint64(len(s)))
			inner = append(inner, s...)
		}
	}
	w.lenDelim(inner)
}

/* ============================== reader ============================== */

// reader 顺序消费字节。对照 Rust Reader<'a>。
type reader struct {
	data []byte
	pos  int
}

func newReader(data []byte) *reader {
	return &reader{data: data, pos: 0}
}

// remaining 剩余未读字节数。
func (r *reader) remaining() int {
	return len(r.data) - r.pos
}

// readByte 读一个字节；越界返回 ErrTruncated。
func (r *reader) readByte() (byte, error) {
	if r.pos >= len(r.data) {
		return 0, ErrTruncated
	}
	b := r.data[r.pos]
	r.pos++
	return b, nil
}

// readVarint 读无符号 varint：最多 10 字节；第 10 字节（i==9）只允许最低位（溢出检测）。
// 对照 Rust Reader::read_varint。
func (r *reader) readVarint() (uint64, error) {
	var result uint64
	for i := 0; i < 10; i++ {
		b, err := r.readByte()
		if err != nil {
			return 0, err
		}
		// 第 10 字节（i==9）：u64 已占 63 位，只剩 1 位可用；除最低位外有值即溢出。
		if i == 9 && (b&0xFE) != 0 {
			return 0, ErrVarintOverflow
		}
		result |= uint64(b&0x7f) << (uint(i) * 7)
		if b&0x80 == 0 {
			return result, nil // 续位为 0，结束
		}
	}
	return 0, ErrVarintOverflow
}

// readLen 读 LENGTH_DELIMITED 的长度：varint 且 ≤ 剩余字节（防伪造长度触发巨量分配）。
// 对照 Rust Reader::read_len。
func (r *reader) readLen() (int, error) {
	n, err := r.readVarint()
	if err != nil {
		return 0, err
	}
	if n > uint64(r.remaining()) {
		return 0, ErrLengthExceeds
	}
	return int(n), nil
}

// readI64 读 zigzag 整型。
func (r *reader) readI64() (int64, error) {
	v, err := r.readVarint()
	if err != nil {
		return 0, err
	}
	return zigzagDec(v), nil
}

// readBool 读裸 varint bool（非 0 即 true）。
func (r *reader) readBool() (bool, error) {
	v, err := r.readVarint()
	if err != nil {
		return false, err
	}
	return v != 0, nil
}

// take 取 n 字节切片并前移；n 超剩余返回 ErrLengthExceeds（对齐 Rust take 的错误语义）。
func (r *reader) take(n int) ([]byte, error) {
	if n > r.remaining() {
		return nil, ErrLengthExceeds
	}
	s := r.data[r.pos : r.pos+n]
	r.pos += n
	return s, nil
}

// readStr 读字符串（LD，限 maxStrLen，校验 UTF-8）。对照 Rust Reader::read_str。
func (r *reader) readStr() (string, error) {
	n, err := r.readLen()
	if err != nil {
		return "", err
	}
	if n > maxStrLen {
		return "", ErrLengthExceeds
	}
	b, err := r.take(n)
	if err != nil {
		return "", err
	}
	if !validUTF8(b) {
		return "", ErrUtf8
	}
	return string(b), nil
}

// readBytes 读 byte[]（LD，限 maxBytesLen）。对照 Rust Reader::read_bytes。
// 拷贝一份（不持有底层切片），与 Rust to_vec 一致。
func (r *reader) readBytes() ([]byte, error) {
	n, err := r.readLen()
	if err != nil {
		return nil, err
	}
	if n > maxBytesLen {
		return nil, ErrLengthExceeds
	}
	b, err := r.take(n)
	if err != nil {
		return nil, err
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out, nil
}

// readStrArray 读 String[]：外层 LD，内层 [count][每元素 len+bytes]；元素 len=0 → nil。
// 对照 Rust Reader::read_str_array（含 §11.8 防放大设防 + 内层 trailing 检查）。
func (r *reader) readStrArray() ([]*string, error) {
	n, err := r.readLen()
	if err != nil {
		return nil, err
	}
	inner, err := r.take(n)
	if err != nil {
		return nil, err
	}
	ir := newReader(inner)
	count, err := ir.readVarint()
	if err != nil {
		return nil, err
	}
	// 设防：count ≤ 内层剩余字节（每元素至少 1 字节）且 ≤ 元素数硬上限，
	// 防"小帧放大成巨量分配"。
	if count > uint64(ir.remaining()) || count > maxArrayElems {
		return nil, ErrLengthExceeds
	}
	// 预分配按上限封顶（min 4096），合法大数组靠 append 自然增长。
	cap0 := int(count)
	if cap0 > 4096 {
		cap0 = 4096
	}
	out := make([]*string, 0, cap0)
	for i := uint64(0); i < count; i++ {
		l, err := ir.readLen()
		if err != nil {
			return nil, err
		}
		if l > maxStrLen {
			return nil, ErrLengthExceeds
		}
		if l == 0 {
			out = append(out, nil) // len 0 → None/nil（与 Rust 一致）
			continue
		}
		b, err := ir.take(l)
		if err != nil {
			return nil, err
		}
		if !validUTF8(b) {
			return nil, ErrUtf8
		}
		s := string(b)
		out = append(out, &s)
	}
	// 内层不允许 trailing（对照 Rust 内层 reader 的 remaining != 0 检查）。
	if ir.remaining() != 0 {
		return nil, &TrailingBytesError{Remaining: ir.remaining()}
	}
	return out, nil
}

// readBitmap 读 k 字节小端 bitmap。对照 Rust Reader::read_bitmap。
func (r *reader) readBitmap(k int) (uint64, error) {
	b, err := r.take(k)
	if err != nil {
		return 0, err
	}
	var bm uint64
	for i, x := range b {
		bm |= uint64(x) << (uint(i) * 8)
	}
	return bm, nil
}

// skipValue 跳过未知 tag 的 value（VARINT_TLV 跨版本兼容）。对照 Rust Reader::skip_value。
func (r *reader) skipValue(wt uint64) error {
	switch wt {
	case wtVarint:
		_, err := r.readVarint()
		return err
	case wtLen:
		n, err := r.readLen()
		if err != nil {
			return err
		}
		_, err = r.take(n)
		return err
	default:
		// 未知 wire type，无法跳过。tag 上下文未知，置 0（对齐 Rust）。
		return &WireTypeMismatchError{Tag: 0, Expected: 0, Actual: wt}
	}
}

// expectEnd 解码收尾：不允许 trailing bytes。对照 Rust Reader::expect_end。
func (r *reader) expectEnd() error {
	if r.remaining() != 0 {
		return &TrailingBytesError{Remaining: r.remaining()}
	}
	return nil
}

// validUTF8 校验 UTF-8。Go 的 utf8.Valid 拒绝过长编码/孤立代理对等非法序列，
// 语义与 Rust str::from_utf8 一致——非法即报 ErrUtf8，不静默替换成 U+FFFD。
func validUTF8(b []byte) bool {
	return utf8.Valid(b)
}
