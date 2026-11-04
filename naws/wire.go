// ============================================================================
// ws/wire.go —— NASA wire 帧:[4B len BE][1B type][1B mode][payload]。
// len = 2 + len(payload)(覆盖 type+mode+payload)。对照 Rust ws/src/wire.rs。
// TCP 与 WS 共享此 codec(WS 把 binary message 喂进同一解码)。
//
// 帧载荷就是 proto 编码后的字节(上层再按 mode 解 naws_proto.Message)。
//
// 【Phase 2 帧 I/O 减分配】
//   - 控制帧 ping/pong 是**常量字节**,预编一次全局共享(EncodeFrame 的不可变共享契约天然成立),
//     心跳热路径 0 分配。
//   - 新增 caller-owned 缓冲原语 EncodeFrameInto / ReadFrameInto:把"分配缓冲"交给调用方,
//     配合 GetFrameBuffer/PutFrameBuffer(sync.Pool)即可在调用方掌控生命周期时实现 0 allocs/op。
//   - **EncodeFrame/ReadFrame 现有签名与语义一律不变**:其返回值会逃逸(fan-out 共享 / Payload 交业务
//     handler),无单一归还点,故仍走一次分配——这是安全边界,不是遗漏(见 EncodeFrame / 池注释)。
// ============================================================================

package naws

import (
	"encoding/binary"
	"errors"
	"io"
	"sync"
)

// 帧类型(1 byte)。对照 Rust frame_type 模块。
const (
	FrameAuth      uint8 = 0x01
	FrameAuthResp  uint8 = 0x02
	FrameEvent     uint8 = 0x03
	FrameEventAck  uint8 = 0x04
	FramePing      uint8 = 0x05
	FramePong      uint8 = 0x06
	FrameBroadcast uint8 = 0x07
	FrameClose     uint8 = 0x08
)

// mode byte = naws_proto.Mode.Ordinal()。控制帧固定 VARINT(1)。
// 这里复用 naws_proto.Mode 的取值即可,wireMode* 仅为可读别名。
const (
	wireModeJSON   uint8 = 0 // = naws_proto.JsonBytes
	wireModeVarint uint8 = 1 // = naws_proto.VarintTlv
	wireModeBitpck uint8 = 2 // = naws_proto.BitpackTlv
)

// frameHeaderLen 帧头字节数:4B len + 1B type + 1B mode。
const frameHeaderLen = 6

// maxPooledFrameBuf 归还入池的缓冲容量上限(64 KiB)。超此不归还、任其 GC,防池长期占用大块内存。
const maxPooledFrameBuf = 64 << 10

// ErrFrameTooLarge 帧声明长度超过 maxFrame(§11.8 设防:防 OOM/DoS)。
var ErrFrameTooLarge = errors.New("ws: frame exceeds max_frame")

// ErrFrameTooSmall 帧 body 不足 type+mode 两字节(§11.8)。
var ErrFrameTooSmall = errors.New("ws: frame body < 2 bytes")

// Frame 入站解出的帧。Payload 是 opaque 字节(业务/上层再按 Mode 解 naws_proto.Message)。
// 对照 Rust struct Frame { typ, mode, payload }。
type Frame struct {
	Typ     uint8
	Mode    uint8
	Payload []byte
}

// EncodeFrameInto 把一帧编码进 **调用方提供的缓冲 dst**(零分配原语)。
//   - 当 cap(dst) ≥ 6+len(payload) 时**复用** dst 底层数组,0 堆分配;否则按需 make 一次。
//   - 返回填好的切片(可能与 dst 别名,也可能是新分配的;调用方应以返回值为准并写回自己的池槽)。
//
// 与 EncodeFrame 共用同一最后不变量(u32 长度上限),保证两条路径行为一致。
func EncodeFrameInto(dst []byte, typ, mode uint8, payload []byte) []byte {
	n := len(payload)
	// 最后一道不变量(fail-loud,对齐 Rust wire.rs 的 u32::try_from(...).expect)：长度超 u32 则 panic,
	// 而非静默 uint32() 回绕出损坏帧头致协议 desync。实际由 Session.maxFrame(默认 16MiB)在上游拦截,不可达。
	if uint64(frameHeaderLen-2+n) > 0xFFFFFFFF {
		panic("ws: frame length exceeds u32 wire limit (Session.maxFrame should cap upstream)")
	}
	total := frameHeaderLen + n
	if cap(dst) < total {
		dst = make([]byte, total)
	} else {
		dst = dst[:total]
	}
	binary.BigEndian.PutUint32(dst[0:4], uint32(2+n))
	dst[4] = typ
	dst[5] = mode
	copy(dst[frameHeaderLen:], payload)
	return dst
}

// EncodeFrame 出站统一入口:把一帧编码成完整 []byte(头+payload 一次成形)。
//
// 【零拷贝 fan-out】返回的 []byte 在 fan-out 时被当作**只读共享**字节投递给 N 个 Outbox——
// 等价于 Rust 的 Bytes::clone()(retainedDuplicate)。Go 的切片本身就是 (ptr,len,cap) 三元组,
// 多个 Outbox 共享同一底层数组只需复制切片头,不复制底层字节。**约定:帧一旦编码完成即视为
// 不可变,任何持有者都不得写入**——这是零拷贝共享成立的前提(与 Rust Bytes 的不可变共享同义)。
//
// 【为何 EncodeFrame 自身不入池】返回值随后被压入 N 个 Outbox 队列、由各自 writer goroutine 异步
// 写 socket,**无单一归还点**(最后一个 writer 写完才可释放,但谁是最后一个不可知)。把它入池会
// use-after-free。需 0 分配的单目标场景请改用 EncodeFrameInto + Get/PutFrameBuffer 自行掌控生命周期。
func EncodeFrame(typ, mode uint8, payload []byte) []byte {
	// dst=nil → cap 0 < total → EncodeFrameInto 内 make 一次,行为与历史实现逐字节一致。
	return EncodeFrameInto(nil, typ, mode, payload)
}

// 预编控制帧:ping/pong 载荷恒空、字节恒定,全局共享一份不可变副本(契约同 fan-out)。心跳热路径 0 分配。
var (
	pingFrameBytes = EncodeFrame(FramePing, wireModeVarint, nil)
	pongFrameBytes = EncodeFrame(FramePong, wireModeVarint, nil)
)

// pingFrame / pongFrame 控制帧便捷构造(空 payload,VARINT mode)。返回全局共享只读帧,**不得写入**。
func pingFrame() []byte { return pingFrameBytes }
func pongFrame() []byte { return pongFrameBytes }

// ── 帧缓冲池(sync.Pool):供调用方掌控生命周期的 0 分配出/入站 ──

// frameBufPool 复用出/入站临时字节缓冲。存 *[]byte(指针)而非 []byte,避免每次 Get/Put 的接口装箱逃逸。
var frameBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 512) // 起始 512B,容纳绝大多数控制/小业务帧;不足时按需增长
		return &b
	},
}

// GetFrameBuffer 从池租一个**长度 0**的字节缓冲(容量随历史使用增长)。配套 PutFrameBuffer 归还。
//
// 典型用法(0 allocs/op):
//
//	bp := GetFrameBuffer()
//	frame := EncodeFrameInto((*bp)[:0], typ, mode, payload)
//	*bp = frame      // 写回:若 EncodeFrameInto 因扩容返回了新底层数组,保留之
//	// ... 同步使用 frame(写 socket / 拷贝出去)...
//	PutFrameBuffer(bp)
func GetFrameBuffer() *[]byte {
	bp := frameBufPool.Get().(*[]byte)
	*bp = (*bp)[:0]
	return bp
}

// PutFrameBuffer 归还缓冲。超 maxPooledFrameBuf 的大缓冲不入池(任其 GC),防池常驻大内存。
// 归还后调用方**不得**再引用该缓冲或其切片(否则与后续租用者数据竞争)。
func PutFrameBuffer(bp *[]byte) {
	if bp == nil || cap(*bp) > maxPooledFrameBuf {
		return
	}
	*bp = (*bp)[:0]
	frameBufPool.Put(bp)
}

// FrameCodec 入站解帧器(只解码;出站走 EncodeFrame)。长度前缀切帧 + maxFrame 上限。
//
// 与 Rust tokio_util Decoder(对一块 BytesMut 反复 decode)不同,Go 这里直接面向流:
// ReadFrame 从 io.Reader 用 io.ReadFull 读 4B 长度头、再读 len 字节 body。io.ReadFull 天然
// 处理**半包**(底层 TCP 可能一次只到半个帧,ReadFull 会阻塞补齐);**粘包**(一次到多个帧)
// 由调用方循环 ReadFrame 自然切开。
type FrameCodec struct {
	maxFrame int
}

// NewFrameCodec 构造解帧器。maxFrame 是 body 声明长度(type+mode+payload)的上限,
// 与 EncodeFrame 写入的 len 字段同口径。
func NewFrameCodec(maxFrame int) *FrameCodec {
	if maxFrame < 2 {
		maxFrame = 2
	}
	return &FrameCodec{maxFrame: maxFrame}
}

// ReadFrameInto 把下一帧 body 读进**调用方提供的缓冲 dst**(零分配原语)。
//   - 当 cap(dst) ≥ 帧 body 长度时复用 dst,0 堆分配;否则按需 make。
//   - 返回 (Frame, 使用过的缓冲, err)。**Frame.Payload 别名该缓冲**——调用方须在**归还/复用缓冲前**
//     用完(或拷出)Payload;典型搭配 GetFrameBuffer/PutFrameBuffer 由调用方掌控生命周期。
//
// 长度/EOF 语义与 ReadFrame 完全一致。
func (c *FrameCodec) ReadFrameInto(r io.Reader, dst []byte) (Frame, []byte, error) {
	// 头 4B 读进 **dst 前部**而非独立栈数组:栈数组 hdr[:] 传给虚调用 io.Reader.Read 会被逃逸分析
	// 判为逃逸 → 每帧多一次 4B 堆分配。读进调用方缓冲(本就在堆/由调用方持有)则 0 额外分配。
	if cap(dst) < frameHeaderLen {
		dst = make([]byte, frameHeaderLen) // 仅 nil/极小缓冲入此(ReadFrame 分配路径);池缓冲 cap 远大于此
	}
	head := dst[:4]
	if _, err := io.ReadFull(r, head); err != nil {
		// 帧边界处的 EOF 原样上抛(io.EOF);读 header 中途断开 → ErrUnexpectedEOF。
		return Frame{}, dst, err
	}
	length := int(binary.BigEndian.Uint32(head))
	// §11.8:body 至少含 type+mode 两字节。
	if length < 2 {
		return Frame{}, dst, ErrFrameTooSmall
	}
	if length > c.maxFrame {
		return Frame{}, dst, ErrFrameTooLarge
	}
	// body 读进 dst[:length](覆盖刚才的头字节——length 已解析完,头不再需要)。cap 够则复用,0 分配。
	if cap(dst) < length {
		dst = make([]byte, length)
	} else {
		dst = dst[:length]
	}
	if _, err := io.ReadFull(r, dst); err != nil {
		// body 不足(半包)→ io.ReadFull 返回 io.ErrUnexpectedEOF;不会把半帧当完整帧。
		return Frame{}, dst, err
	}
	return Frame{Typ: dst[0], Mode: dst[1], Payload: dst[2:length]}, dst, nil
}

// ReadFrame 从 r 读出下一帧:先 io.ReadFull(4B) 读 len,校验 [2, maxFrame],再 io.ReadFull(len)。
//   - 流正常 EOF(帧边界处)→ 返回 (Frame{}, io.EOF);
//   - 读到一半 EOF → io.ReadFull 返回 io.ErrUnexpectedEOF(半包未补齐即断流);
//   - 长度非法 → ErrFrameTooSmall / ErrFrameTooLarge。
//
// 每帧独立分配 body(Payload 交业务 handler 逃逸,无法复用同一缓冲)。需 0 分配且能掌控 Payload
// 生命周期的内部读循环,请改用 ReadFrameInto + Get/PutFrameBuffer。
func (c *FrameCodec) ReadFrame(r io.Reader) (Frame, error) {
	// dst=nil → ReadFrameInto 内按 length make 一次,行为与历史实现逐字节一致。
	f, _, err := c.ReadFrameInto(r, nil)
	return f, err
}
