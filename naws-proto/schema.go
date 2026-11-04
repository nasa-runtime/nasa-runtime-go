// ============================================================================
// ws/proto/schema.go —— 5 个 wire 结构（信封 / 控制帧 / 集群事件）。
//
// 对照 Rust ws-proto/src/schema.rs。Rust 用 #[derive(ProtocolBytes)] 编译期生成
// BITPACK_TLV/VARINT_TLV 编解码；Go 无过程宏，且只有 5 个结构、字段类型少
// （Str/Bytes/StrArray/I64/I32/I8/Bool），故每个结构手写 encode/decode 最可控、最易逐字节对齐。
//
// 建模约定（与 Rust Option 一一对应，保证 BITPACK presence 位语义一致）：
//   - Rust Option<String>             → Go *string         （nil = None / 缺省）
//   - Rust Option<Vec<u8>> (byte[])   → Go []byte          （nil = None；空切片 = Some(空)）
//   - Rust Option<Vec<Option<String>>>→ Go []*string       （nil = None；空切片 = Some(空)）
//   - Rust primitive(i64/i32/i8/bool) → Go int64/int32/int8/bool（恒编码，BITPACK 位恒 1）
//
// 字段 tag 见各结构注释。所有 codec 走统一 fieldSpec 表驱动（见 codec.go），
// 表里字段已按 tag 升序排列——BITPACK 的位序与紧排顺序都依赖这个升序。
// ============================================================================

package naws_proto

// ── Message：消息信封。默认 BITPACK_TLV，也支持 VARINT_TLV。9 字段。 ──
type Message struct {
	Events     []*string // tag 10  字符串数组（可空）
	FromUID    *string   // tag 20  来源 uid（可空）
	FromClient *string   // tag 30  来源 client（可空）
	Routers    []*string // tag 40  路由数组（可空）
	Group      *string   // tag 50  分组（可空）
	UIDs       []*string // tag 60  收件 uid 数组（可空）
	Excludes   []*string // tag 70  排除 uid 数组（可空）
	Payload    []byte    // tag 80  二进制负载（可空，byte[]）
	AckID      int64     // tag 90  primitive，恒编码
}

// ── AuthRequest：鉴权请求（控制帧，服务端按 VARINT_TLV 收发）。8 字段，全可空。 ──
type AuthRequest struct {
	Token        *string   // tag 10
	Endpoint     *string   // tag 20
	DeviceID     *string   // tag 30
	Version      *string   // tag 40
	QueryKeys    []*string // tag 50
	QueryValues  []*string // tag 60
	HeaderKeys   []*string // tag 70
	HeaderValues []*string // tag 80
}

// ── AuthResponse：鉴权响应。ok/heartbeat 恒编码。4 字段。 ──
type AuthResponse struct {
	OK                 bool    // tag 10  裸 varint（不 zigzag），恒编码
	SessionID          *string // tag 20  可空
	ErrMsg             *string // tag 30  可空
	HeartbeatTimeoutMs int64   // tag 40  恒编码
}

// ── CloseReason：关闭原因。code 恒编码。2 字段。 ──
type CloseReason struct {
	Code   int32   // tag 10  恒编码（int，zigzag）
	Reason *string // tag 20  可空
}

// CloseReason 的标准关闭码（对照 Rust CloseReason::CODE_*）。
const (
	CodeNormal          int32 = 1000
	CodeTimeout         int32 = 1001
	CodeAuthFailed      int32 = 1002
	CodeEndpointRemoved int32 = 1003
	CodeKicked          int32 = 1004
	CodeServerShutdown  int32 = 1005
	CodeProtocolError   int32 = 1006
)

// ── ClusterEvent：集群事件（BITPACK_TLV）。timestamp / message_mode 恒编码。7 字段。 ──
type ClusterEvent struct {
	SourceNode   *string   // tag 10  可空
	Timestamp    int64     // tag 20  恒编码
	TraceID      *string   // tag 30  可空
	MessageMode  int8      // tag 40  byte，zigzag，恒编码 = Mode.Ordinal()
	MessageBytes []byte    // tag 50  可空，byte[]
	TargetNodes  []*string // tag 60  可空
	// SourceIncarnation 发送方 boot id（incarnation fencing token）。
	// presence 与 data 事件都带，接收端统一围栏：旧实例的迟到消息一律拒绝。
	SourceIncarnation *string // tag 70  可空
}
