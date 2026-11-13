// ============================================================================
// ws/proto/mode.go —— 序列化模式 Mode，对照 Rust ws-proto/src/lib.rs 的 enum Mode。
//
// 【字节保真硬约束】Mode 的 ordinal 必须与 Java ProtocolBytes.Mode 的枚举次序一致：
// 它既是 Frame 头部的 mode byte，也是 ClusterEvent.messageMode 的取值（Java 用 Mode.ordinal()）。
//   JsonBytes=0, VarintTlv=1, BitpackTlv=2, FastFixed=3
// 错一个数字，整个 ws 集群/客户端就握手不上。
// ============================================================================

package naws_proto

// Mode 是序列化模式。底层是 uint8，数值即 wire 上的 mode byte（ordinal）。
type Mode uint8

const (
	// JsonBytes JSON 字节编码（Jackson 兼容）。ordinal=0。
	JsonBytes Mode = 0
	// VarintTlv VARINT_TLV（protobuf 风格 tag-length-value）。ordinal=1。
	VarintTlv Mode = 1
	// BitpackTlv BITPACK_TLV（bitmap 头 + 按 tag 升序紧排值）。ordinal=2。
	BitpackTlv Mode = 2
	// FastFixed 按原FixedPlan编码非空primitive；含引用字段的内置结构仍拒绝该模式。ordinal=3。
	FastFixed Mode = 3
)

// ModeFromOrdinal 业务作用：将线协议模式编号还原为固定枚举，不把未知编号降级为其它编码。
// 参数说明：
// - v：原帧交付的模式编号。
// 返回：0至3对应的模式及true，未知编号为0和false；识别模式不代表当前schema适用。
func ModeFromOrdinal(v uint8) (Mode, bool) {
	switch v {
	case 0:
		return JsonBytes, true
	case 1:
		return VarintTlv, true
	case 2:
		return BitpackTlv, true
	case 3:
		return FastFixed, true
	default:
		return 0, false
	}
}

// Ordinal 业务作用：交付当前模式的线协议编号，保持帧头与集群事件的编码身份一致。
// 参数说明: 无。
// 返回：原uint8编号，不判断宿主是否已选择适用的schema。
func (m Mode) Ordinal() uint8 {
	return uint8(m)
}
