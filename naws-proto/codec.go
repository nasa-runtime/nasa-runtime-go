// ============================================================================
// ws/proto/codec.go —— 三套编解码的统一实现（手写复刻 Rust 派生宏生成的代码）。
//
// Rust 的 #[derive(ProtocolBytes)] 对每个结构生成 __encode_bitpack/__decode_bitpack/
// __encode_varint/__decode_varint 与 WireCodec impl。Go 无宏，这里用 **表驱动**：
// 每个结构提供一张 []fieldSpec（按 tag 升序），描述每个字段的 tag/kind 及读写闭包，
// 再由通用 encodeBitpack/decodeBitpack/encodeVarint/decodeVarint 按表驱动——
// 与宏生成代码逐字节一致，且把每结构的样板压到最小。
//
// 三套 wire 格式（务必与 Rust 一致）：
//   VARINT_TLV ：对每个"存在"字段顺序写 [key=varint(tag<<3|wt)][value]；可空字段缺则整段省略。
//                解码按 key 分派，未知 tag 调 skipValue 跳过（跨版本兼容）。
//   BITPACK_TLV：先写 bitmap（按字段数取 1/2/4/8 字节，小端），bit i 对应第 i 个字段（tag 升序）；
//                再按 tag 升序、仅对"置位"字段紧排 value（无 key）。primitive 位恒 1。
//   JSON_BYTES ：见 json.go（serde/Jackson 兼容）。
// ============================================================================

package naws_proto

// kind 字段的 wire 类别（对照 Rust 派生宏的 enum Kind）。
type kind uint8

const (
	kStr      kind = iota // *string         → LD，可空
	kBytes                // []byte           → LD，可空
	kStrArray             // []*string        → LD，可空
	kI64                  // int64            → VARINT zigzag，恒编码
	kI32                  // int32            → VARINT zigzag，恒编码
	kI8                   // int8             → VARINT zigzag，恒编码
	kBool                 // bool             → VARINT 裸，恒编码
	kI16
	kU16
	kF32
	kF64
)

// nullable 可空（引用）字段：BITPACK 按 present 置位，VARINT 缺则省略。
func (k kind) nullable() bool {
	return k == kStr || k == kBytes || k == kStrArray
}

// wireType 业务作用：根据固定字段种类裁决标签中的线类型。
// 参数说明: 无。
// 返回：引用为长度分隔，F32 和 F64 分别使用定宽类别，其它标量使用变长整数。
func (k kind) wireType() uint64 {
	switch k {
	case kStr, kBytes, kStrArray:
		return wtLen
	case kF32:
		return schemaWireF32
	case kF64:
		return schemaWireF64
	default:
		return wtVarint
	}
}

// fieldSpec 描述一个字段的编解码挂钩。get/set 闭包绑定到具体结构实例上。
//   - present：仅 nullable 字段用；返回该字段是否"存在"（非 nil）。primitive 永远视为存在。
//   - writeVal：把字段值写进 writer（不含 key/bitmap）。
//   - readVal ：从 reader 读出字段值并写回结构。
type fieldSpec struct {
	tag      uint64
	kind     kind
	present  func() bool
	writeVal func(w *writer)
	readVal  func(r *reader) error
}

// bitmapBytes 按字段数确定 bitmap 字节数（对照 Rust 派生宏：≤8→1, ≤16→2, ≤32→4, 否则 8）。
func bitmapBytes(n int) int {
	switch {
	case n <= 8:
		return 1
	case n <= 16:
		return 2
	case n <= 32:
		return 4
	default:
		return 8
	}
}

/* ============================== BITPACK_TLV ============================== */

// encodeBitpack 通用 BITPACK 编码。specs 必须按 tag 升序。
func encodeBitpack(specs []fieldSpec) []byte {
	n := len(specs)
	k := bitmapBytes(n)
	// 计算 bitmap：bit i 对应 specs[i]。nullable 按 present 置位，primitive 恒置 1。
	var bm uint64
	for i, s := range specs {
		if !s.kind.nullable() || s.present() {
			bm |= uint64(1) << uint(i)
		}
	}
	w := &writer{}
	w.bitmap(bm, k)
	// 按 tag 升序紧排 value（仅置位字段），无 key。
	for i, s := range specs {
		if bm&(uint64(1)<<uint(i)) != 0 {
			s.writeVal(w)
		}
	}
	return w.buf
}

// decodeBitpack 通用 BITPACK 解码。
func decodeBitpack(specs []fieldSpec, data []byte) error {
	n := len(specs)
	k := bitmapBytes(n)
	r := newReader(data)
	bm, err := r.readBitmap(k)
	if err != nil {
		return err
	}
	// 校验 bitmap 不含 schema 字段范围外的位（对照 Rust valid mask 检查）。
	var valid uint64
	if n >= 64 {
		valid = ^uint64(0)
	} else {
		valid = (uint64(1) << uint(n)) - 1
	}
	if bm&^valid != 0 {
		return ErrBadBitmap
	}
	// 按位、按 tag 升序读 value。
	for i, s := range specs {
		if bm&(uint64(1)<<uint(i)) != 0 {
			if err := s.readVal(r); err != nil {
				return err
			}
		}
	}
	return r.expectEnd()
}

/* ============================== VARINT_TLV ============================== */

// encodeVarint 通用 VARINT 编码。specs 按 tag 升序（输出顺序也随之确定）。
func encodeVarint(specs []fieldSpec) []byte {
	w := &writer{}
	for _, s := range specs {
		// 可空字段缺则整段省略；primitive 恒写。
		if s.kind.nullable() && !s.present() {
			continue
		}
		w.key(s.tag, s.kind.wireType())
		s.writeVal(w)
	}
	return w.buf
}

// decodeVarint 通用 VARINT 解码：循环读 key，按 tag 分派；未知 tag skipValue。
func decodeVarint(specs []fieldSpec, data []byte) error {
	// 建 tag→spec 索引，等价宏生成的 match 分支。
	byTag := make(map[uint64]*fieldSpec, len(specs))
	for i := range specs {
		byTag[specs[i].tag] = &specs[i]
	}
	r := newReader(data)
	for r.remaining() > 0 {
		key, err := r.readVarint()
		if err != nil {
			return err
		}
		tag := key >> 3
		wt := key & 7
		s, ok := byTag[tag]
		if !ok {
			// 未知 tag：跨版本兼容，按 wire type 跳过。
			if err := r.skipValue(wt); err != nil {
				return err
			}
			continue
		}
		// 已知 tag：校验 wire type 必须与 schema 一致。
		if err := checkWT(tag, s.kind.wireType(), wt); err != nil {
			return err
		}
		if err := s.readVal(r); err != nil {
			return err
		}
	}
	// 注意：VARINT 解码不做 expectEnd——循环以 remaining()==0 自然结束。
	return nil
}

/* ============================== 字段闭包构造 helper ============================== */
// 下列 helper 把"字段地址"包装成 fieldSpec，复刻派生宏对各 Kind 生成的读写代码。

func specStr(tag uint64, p **string) fieldSpec {
	return fieldSpec{
		tag:     tag,
		kind:    kStr,
		present: func() bool { return *p != nil },
		writeVal: func(w *writer) {
			if *p != nil {
				w.valStr(**p)
			}
		},
		readVal: func(r *reader) error {
			s, err := r.readStr()
			if err != nil {
				return err
			}
			*p = &s
			return nil
		},
	}
}

func specBytes(tag uint64, p *[]byte) fieldSpec {
	return fieldSpec{
		tag:     tag,
		kind:    kBytes,
		present: func() bool { return *p != nil },
		writeVal: func(w *writer) {
			if *p != nil {
				w.valBytes(*p)
			}
		},
		readVal: func(r *reader) error {
			b, err := r.readBytes()
			if err != nil {
				return err
			}
			*p = b
			return nil
		},
	}
}

func specStrArray(tag uint64, p *[]*string) fieldSpec {
	return fieldSpec{
		tag:     tag,
		kind:    kStrArray,
		present: func() bool { return *p != nil },
		writeVal: func(w *writer) {
			if *p != nil {
				w.valStrArray(*p)
			}
		},
		readVal: func(r *reader) error {
			a, err := r.readStrArray()
			if err != nil {
				return err
			}
			*p = a
			return nil
		},
	}
}

func specI64(tag uint64, p *int64) fieldSpec {
	return fieldSpec{
		tag:      tag,
		kind:     kI64,
		present:  func() bool { return true },
		writeVal: func(w *writer) { w.valI64(*p) },
		readVal: func(r *reader) error {
			v, err := r.readI64()
			if err != nil {
				return err
			}
			*p = v
			return nil
		},
	}
}

func specI32(tag uint64, p *int32) fieldSpec {
	return fieldSpec{
		tag:      tag,
		kind:     kI32,
		present:  func() bool { return true },
		writeVal: func(w *writer) { w.valI64(int64(*p)) },
		readVal: func(r *reader) error {
			v, err := r.readI64()
			if err != nil {
				return err
			}
			*p = int32(v) // 截到 i32（对齐 Rust `as i32`）
			return nil
		},
	}
}

func specI8(tag uint64, p *int8) fieldSpec {
	return fieldSpec{
		tag:      tag,
		kind:     kI8,
		present:  func() bool { return true },
		writeVal: func(w *writer) { w.valI64(int64(*p)) },
		readVal: func(r *reader) error {
			v, err := r.readI64()
			if err != nil {
				return err
			}
			*p = int8(v) // 截到 i8（对齐 Rust `as i8`）
			return nil
		},
	}
}

func specBool(tag uint64, p *bool) fieldSpec {
	return fieldSpec{
		tag:      tag,
		kind:     kBool,
		present:  func() bool { return true },
		writeVal: func(w *writer) { w.valBool(*p) },
		readVal: func(r *reader) error {
			b, err := r.readBool()
			if err != nil {
				return err
			}
			*p = b
			return nil
		},
	}
}

/* ============================== 各结构 fieldSpec 表（tag 升序） ============================== */

func (m *Message) specs() []fieldSpec {
	return []fieldSpec{
		specStrArray(10, &m.Events),
		specStr(20, &m.FromUID),
		specStr(30, &m.FromClient),
		specStrArray(40, &m.Routers),
		specStr(50, &m.Group),
		specStrArray(60, &m.UIDs),
		specStrArray(70, &m.Excludes),
		specBytes(80, &m.Payload),
		specI64(90, &m.AckID),
	}
}

func (a *AuthRequest) specs() []fieldSpec {
	return []fieldSpec{
		specStr(10, &a.Token),
		specStr(20, &a.Endpoint),
		specStr(30, &a.DeviceID),
		specStr(40, &a.Version),
		specStrArray(50, &a.QueryKeys),
		specStrArray(60, &a.QueryValues),
		specStrArray(70, &a.HeaderKeys),
		specStrArray(80, &a.HeaderValues),
	}
}

func (a *AuthResponse) specs() []fieldSpec {
	return []fieldSpec{
		specBool(10, &a.OK),
		specStr(20, &a.SessionID),
		specStr(30, &a.ErrMsg),
		specI64(40, &a.HeartbeatTimeoutMs),
	}
}

func (c *CloseReason) specs() []fieldSpec {
	return []fieldSpec{
		specI32(10, &c.Code),
		specStr(20, &c.Reason),
	}
}

func (c *ClusterEvent) specs() []fieldSpec {
	return []fieldSpec{
		specStr(10, &c.SourceNode),
		specI64(20, &c.Timestamp),
		specStr(30, &c.TraceID),
		specI8(40, &c.MessageMode),
		specBytes(50, &c.MessageBytes),
		specStrArray(60, &c.TargetNodes),
		specStr(70, &c.SourceIncarnation),
	}
}

/* ============================== WireCodec：公共 API ============================== */

// dispatchEncode 按 mode 把 specs 编码（BITPACK/VARINT）；JSON 由各结构自行走 json.go。
func dispatchEncode(mode Mode, specs []fieldSpec) ([]byte, error) {
	switch mode {
	case BitpackTlv:
		return encodeBitpack(specs), nil
	case VarintTlv:
		return encodeVarint(specs), nil
	case FastFixed:
		return nil, &ErrUnsupported{Mode: "FAST_FIXED"}
	default:
		// JsonBytes 不应走到这里（由各结构 Encode 提前分派）。
		return nil, &ErrUnsupported{Mode: "unknown"}
	}
}

// dispatchDecode 同上（BITPACK/VARINT）。
func dispatchDecode(mode Mode, specs []fieldSpec, data []byte) error {
	switch mode {
	case BitpackTlv:
		return decodeBitpack(specs, data)
	case VarintTlv:
		return decodeVarint(specs, data)
	case FastFixed:
		return &ErrUnsupported{Mode: "FAST_FIXED"}
	default:
		return &ErrUnsupported{Mode: "unknown"}
	}
}

// ── 公共 Encode/Decode（对照 Rust WireCodec trait 的 encode/decode）。 ──
// Encode 把结构按 mode 编成字节；Decode 把字节按 mode 解回结构（解到 receiver）。

func (m *Message) Encode(mode Mode) ([]byte, error) {
	if mode == JsonBytes {
		return jsonEncode(m)
	}
	return dispatchEncode(mode, m.specs())
}

func (m *Message) Decode(mode Mode, data []byte) error {
	if mode == JsonBytes {
		return jsonDecode(data, m)
	}
	return dispatchDecode(mode, m.specs(), data)
}

func (a *AuthRequest) Encode(mode Mode) ([]byte, error) {
	if mode == JsonBytes {
		return jsonEncode(a)
	}
	return dispatchEncode(mode, a.specs())
}

func (a *AuthRequest) Decode(mode Mode, data []byte) error {
	if mode == JsonBytes {
		return jsonDecode(data, a)
	}
	return dispatchDecode(mode, a.specs(), data)
}

func (a *AuthResponse) Encode(mode Mode) ([]byte, error) {
	if mode == JsonBytes {
		return jsonEncode(a)
	}
	return dispatchEncode(mode, a.specs())
}

func (a *AuthResponse) Decode(mode Mode, data []byte) error {
	if mode == JsonBytes {
		return jsonDecode(data, a)
	}
	return dispatchDecode(mode, a.specs(), data)
}

func (c *CloseReason) Encode(mode Mode) ([]byte, error) {
	if mode == JsonBytes {
		return jsonEncode(c)
	}
	return dispatchEncode(mode, c.specs())
}

func (c *CloseReason) Decode(mode Mode, data []byte) error {
	if mode == JsonBytes {
		return jsonDecode(data, c)
	}
	return dispatchDecode(mode, c.specs(), data)
}

func (c *ClusterEvent) Encode(mode Mode) ([]byte, error) {
	if mode == JsonBytes {
		return jsonEncode(c)
	}
	return dispatchEncode(mode, c.specs())
}

func (c *ClusterEvent) Decode(mode Mode, data []byte) error {
	if mode == JsonBytes {
		return jsonDecode(data, c)
	}
	return dispatchDecode(mode, c.specs(), data)
}
