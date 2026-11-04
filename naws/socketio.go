// ============================================================================
// ws/socketio.go —— socket.io v5 / engine.io v4 兼容层(对照 Rust ws/src/socketio.rs)。
//
// 纯字符串/JSON 编解码 + NASA 映射,无 IO(可单测、可被 server.go 的 socket.io 接入复用)。
//
// 协议参考:
//   engine.io 文本包:<type char><data>,type: 0 OPEN/1 CLOSE/2 PING/3 PONG/4 MESSAGE/5 UPGRADE/6 NOOP
//   socket.io 包(载于 engine.io MESSAGE 内):<type>[/ns,][ackId]<json>
//     type: 0 CONNECT/1 DISCONNECT/2 EVENT/3 ACK/4 CONNECT_ERROR
//
// NASA 映射(对照 Rust):
//   engine.io 2(PING)→ NASA PING;1(CLOSE)→ CLOSE
//   sio 0(CONNECT,带 auth)→ NASA AUTH(token 取自 connect data 的 "token");1(DISCONNECT)→ CLOSE
//   sio 2(EVENT)→ NASA EVENT(event=args[0],payload=args[1] 的 JSON 字节);3(ACK)→ 丢弃
//   出站:AUTH_RESP ok → sio CONNECT 40{"sid":..};ok=false → CONNECT_ERROR 44{"message":..}
//        EVENT/BROADCAST → 42["event",payload];PONG → engine.io 3;CLOSE → sio DISCONNECT 41
//
// 【Rust→Go 映射】serde_json::Value → json.RawMessage(出站构造)/ 入站直接对原始文本切片操作,
// 避免反复 marshal/unmarshal,逐字节对齐 Rust 的 to_string()。
// ============================================================================

package naws

import (
	"encoding/json"
	"strconv"
	"strings"
)

// EngineType engine.io 包类型。对照 Rust enum EngineType。
type EngineType uint8

const (
	EngineOpen    EngineType = 0
	EngineClose   EngineType = 1
	EnginePing    EngineType = 2
	EnginePong    EngineType = 3
	EngineMessage EngineType = 4
	EngineUpgrade EngineType = 5
	EngineNoop    EngineType = 6
)

// engineTypeFromChar 由首字符解析 engine.io 包类型。返回 (typ, ok)。
func engineTypeFromChar(c byte) (EngineType, bool) {
	if c < '0' || c > '6' {
		return 0, false
	}
	return EngineType(c - '0'), true
}

// char engine.io 类型字符('0'..'6')。
func (t EngineType) char() byte { return '0' + byte(t) }

// EnginePacket engine.io 文本包:<type><data>。对照 Rust struct EnginePacket。
type EnginePacket struct {
	Typ  EngineType
	Data string
}

// Encode 编为文本:类型字符 + data。对照 Rust EnginePacket::encode。
func (p EnginePacket) Encode() string {
	var b strings.Builder
	b.Grow(1 + len(p.Data))
	b.WriteByte(p.Typ.char())
	b.WriteString(p.Data)
	return b.String()
}

// DecodeEnginePacket 解一条 engine.io 文本帧;首字符非法或空 → (zero, false)。
// 对照 Rust EnginePacket::decode。
func DecodeEnginePacket(s string) (EnginePacket, bool) {
	if len(s) == 0 {
		return EnginePacket{}, false
	}
	typ, ok := engineTypeFromChar(s[0])
	if !ok {
		return EnginePacket{}, false
	}
	return EnginePacket{Typ: typ, Data: s[1:]}, true
}

// SioType socket.io 包类型。对照 Rust enum SioType。
type SioType uint8

const (
	SioConnect      SioType = 0
	SioDisconnect   SioType = 1
	SioEvent        SioType = 2
	SioAck          SioType = 3
	SioConnectError SioType = 4
)

func sioTypeFromChar(c byte) (SioType, bool) {
	if c < '0' || c > '4' {
		return 0, false
	}
	return SioType(c - '0'), true
}

func (t SioType) char() byte { return '0' + byte(t) }

// SioPacket socket.io 包:<type>[/ns,][ackId]<json>。默认 namespace "/" 省略。
// Data 用 json.RawMessage(原始 JSON 字节)替代 Rust 的 serde_json::Value:出站构造时直接拼,
// 入站时直接对原始文本片段操作,既保字节保真又免去一次 Value 树构建。nil/空 = null。
// 对照 Rust struct SioPacket。
type SioPacket struct {
	Typ       SioType
	Namespace string
	AckID     int64 // 仅 AckIDSet=true 时有效
	AckIDSet  bool
	Data      json.RawMessage
}

// newSioPacket 默认 namespace "/" 的包。
func newSioPacket(typ SioType, data json.RawMessage) SioPacket {
	return SioPacket{Typ: typ, Namespace: "/", Data: data}
}

// Encode 编为文本。对照 Rust SioPacket::encode:
//
//	type 字符 +(非默认 ns → "/ns,")+(ackId → 数字)+(非 null data → JSON 文本)。
func (p SioPacket) Encode() string {
	var b strings.Builder
	b.WriteByte(p.Typ.char())
	// 非默认 namespace → "/ns,"
	if p.Namespace != "" && p.Namespace != "/" {
		b.WriteString(p.Namespace)
		b.WriteByte(',')
	}
	if p.AckIDSet {
		b.WriteString(strconv.FormatInt(p.AckID, 10))
	}
	// data 非 null 才输出(对齐 Rust !data.is_null())。
	if len(p.Data) > 0 && string(p.Data) != "null" {
		b.Write(p.Data)
	}
	return b.String()
}

// DecodeSioPacket 解一条 socket.io 包(engine.io MESSAGE 的 data)。非法 → (zero, false)。
// 对照 Rust SioPacket::decode。
func DecodeSioPacket(s string) (SioPacket, bool) {
	if len(s) == 0 {
		return SioPacket{}, false
	}
	typ, ok := sioTypeFromChar(s[0])
	if !ok {
		return SioPacket{}, false
	}
	rest := s[1:]

	// namespace:以 '/' 开头则读到 ','(无逗号则整段是 ns、无 data)。
	namespace := "/"
	if strings.HasPrefix(rest, "/") {
		if idx := strings.IndexByte(rest, ','); idx >= 0 {
			namespace = rest[:idx]
			rest = rest[idx+1:]
		} else {
			namespace = rest
			rest = ""
		}
	}

	// ackId:前导 ASCII 数字。
	digitsEnd := 0
	for digitsEnd < len(rest) && rest[digitsEnd] >= '0' && rest[digitsEnd] <= '9' {
		digitsEnd++
	}
	var (
		ackID    int64
		ackIDSet bool
	)
	if digitsEnd > 0 {
		if v, err := strconv.ParseInt(rest[:digitsEnd], 10, 64); err == nil {
			ackID = v
			ackIDSet = true
		}
		rest = rest[digitsEnd:]
	}

	// data:剩余为 JSON(空白则 null)。非法 JSON → 解析失败。
	var data json.RawMessage
	if strings.TrimSpace(rest) == "" {
		data = nil
	} else {
		if !json.Valid([]byte(rest)) {
			return SioPacket{}, false
		}
		data = json.RawMessage(rest)
	}

	return SioPacket{Typ: typ, Namespace: namespace, AckID: ackID, AckIDSet: ackIDSet, Data: data}, true
}

// ── NASA 映射 helper(socket.io 接入用)──────────────────────────────────────

// engineioOpen engine.io OPEN 包(WS 连上后服务端首发:sid + 心跳参数)。对照 Rust engineio_open。
func engineioOpen(sid string, pingIntervalMs, pingTimeoutMs int64, maxPayload int) string {
	// 【字节保真修复·对照 Rust socketio.rs:193 serde_json::json!】Rust ws crate 的 serde_json 未启用
	// preserve_order(见 ws/Cargo.toml:serde_json 无 features),故 json! 的 Value 用 BTreeMap,
	// to_string() 按 key **字母序**输出:maxPayload → pingInterval → pingTimeout → sid → upgrades。
	// 原 Go 按声明序(sid,upgrades,pingInterval,pingTimeout,maxPayload)→ 两端 OPEN 包字节不同;改为字母序对齐。
	data := "{\"maxPayload\":" + strconv.Itoa(maxPayload) +
		",\"pingInterval\":" + strconv.FormatInt(pingIntervalMs, 10) +
		",\"pingTimeout\":" + strconv.FormatInt(pingTimeoutMs, 10) +
		",\"sid\":" + jsonQuote(sid) +
		",\"upgrades\":[]}"
	return EnginePacket{Typ: EngineOpen, Data: data}.Encode()
}

// engineioPong engine.io PONG('3')。对照 Rust engineio_pong。
func engineioPong() string { return EnginePacket{Typ: EnginePong}.Encode() }

// engineioPing engine.io PING('2'):EIO v4 服务端发,客户端回 PONG。对照 Rust engineio_ping。
func engineioPing() string { return EnginePacket{Typ: EnginePing}.Encode() }

// sioConnectOK socket.io CONNECT 成功(40[/ns,]{"sid":..}),在对应 namespace 回应。对照 Rust sio_connect_ok。
func sioConnectOK(sid, namespace string) string {
	sio := newSioPacket(SioConnect, json.RawMessage("{\"sid\":"+jsonQuote(sid)+"}"))
	sio.Namespace = namespace
	return EnginePacket{Typ: EngineMessage, Data: sio.Encode()}.Encode()
}

// sioConnectError socket.io CONNECT_ERROR(44[/ns,]{"message":..})。对照 Rust sio_connect_error。
func sioConnectError(message, namespace string) string {
	sio := newSioPacket(SioConnectError, json.RawMessage("{\"message\":"+jsonQuote(message)+"}"))
	sio.Namespace = namespace
	return EnginePacket{Typ: EngineMessage, Data: sio.Encode()}.Encode()
}

// sioEvent socket.io EVENT(42["event", data]),载于 engine.io MESSAGE。
// data 为已是 JSON 文本的 arg(由 PayloadBridge.Outbound 产出)。对照 Rust sio_event。
func sioEventText(event, argJSON string) string {
	if argJSON == "" {
		argJSON = "null"
	}
	arr := "[" + jsonQuote(event) + "," + argJSON + "]"
	sio := newSioPacket(SioEvent, json.RawMessage(arr))
	return EnginePacket{Typ: EngineMessage, Data: sio.Encode()}.Encode()
}

// sioDisconnect socket.io DISCONNECT(41)。对照 Rust sio_disconnect。
func sioDisconnect() string {
	sio := newSioPacket(SioDisconnect, nil)
	return EnginePacket{Typ: EngineMessage, Data: sio.Encode()}.Encode()
}

// sioAck socket.io ACK(43<ackId><data>):对带 ackId 的 EVENT 的应答。对照 Rust sio_ack。
func sioAck(ackID int64, argJSON string) string {
	if argJSON == "" {
		argJSON = "[]"
	}
	sio := newSioPacket(SioAck, json.RawMessage(argJSON))
	sio.AckID = ackID
	sio.AckIDSet = true
	return EnginePacket{Typ: EngineMessage, Data: sio.Encode()}.Encode()
}

// ── 入站解析:一条 engine.io 文本帧 → 对框架的意图 ──────────────────────────

// SioInboundKind 入站意图类别。对照 Rust enum Inbound。
type SioInboundKind uint8

const (
	// SioInAuth sio CONNECT,携带 auth token。
	SioInAuth SioInboundKind = iota
	// SioInEvent sio EVENT:事件名 + 第二参数(opaque JSON,作 NASA payload)+ 可选 ackId。
	SioInEvent
	// SioInPing engine.io PING(EIO v3 客户端发;服务端回 PONG)。
	SioInPing
	// SioInPong engine.io PONG(EIO v4 客户端对服务端 PING 的应答;刷新心跳)。
	SioInPong
	// SioInClose 关闭(engine.io CLOSE 或 sio DISCONNECT)。
	SioInClose
	// SioInIgnore 其它(UPGRADE/NOOP/ACK/无法识别):忽略。
	SioInIgnore
)

// SioInbound 解析后的入站意图(Go 无带数据枚举,用 Kind + 字段表达)。对照 Rust enum Inbound。
type SioInbound struct {
	Kind      SioInboundKind
	Token     string          // SioInAuth
	Namespace string          // SioInAuth
	Event     string          // SioInEvent
	Data      json.RawMessage // SioInEvent:第二参数原始 JSON(nil=null)
	AckID     int64           // SioInEvent
	AckIDSet  bool            // SioInEvent
}

// parseSioInbound 解一条 engine.io 文本帧成框架意图。对照 Rust parse_inbound。
func parseSioInbound(text string) SioInbound {
	ep, ok := DecodeEnginePacket(text)
	if !ok {
		return SioInbound{Kind: SioInIgnore}
	}
	switch ep.Typ {
	case EnginePing:
		return SioInbound{Kind: SioInPing}
	case EnginePong:
		return SioInbound{Kind: SioInPong}
	case EngineClose:
		return SioInbound{Kind: SioInClose}
	case EngineMessage:
		sp, ok := DecodeSioPacket(ep.Data)
		if !ok {
			return SioInbound{Kind: SioInIgnore}
		}
		switch sp.Typ {
		case SioConnect:
			// auth data 里取 token(socket.io v5 的 auth payload:{"token":".."})。
			token := jsonObjectStringField(sp.Data, "token")
			return SioInbound{Kind: SioInAuth, Token: token, Namespace: sp.Namespace}
		case SioDisconnect:
			return SioInbound{Kind: SioInClose}
		case SioEvent:
			// data 形如 ["event", arg1, ...];取 event 名 + 第二个参数(原始 JSON)。
			event, arg, okArr := sioEventArgs(sp.Data)
			if !okArr || event == "" {
				return SioInbound{Kind: SioInIgnore}
			}
			return SioInbound{Kind: SioInEvent, Event: event, Data: arg, AckID: sp.AckID, AckIDSet: sp.AckIDSet}
		default: // ACK / CONNECT_ERROR:入站不处理
			return SioInbound{Kind: SioInIgnore}
		}
	default: // OPEN/UPGRADE/NOOP 入站忽略
		return SioInbound{Kind: SioInIgnore}
	}
}

// jsonObjectStringField 从一段 JSON 对象里取字符串字段(缺失/非字符串 → "")。
// 用 json.Decode 到 map 即可;auth data 体积小,无需手写解析。
func jsonObjectStringField(raw json.RawMessage, field string) string {
	if len(raw) == 0 {
		return ""
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return ""
	}
	v, ok := m[field]
	if !ok {
		return ""
	}
	var s string
	if err := json.Unmarshal(v, &s); err != nil {
		return ""
	}
	return s
}

// sioEventArgs 从 EVENT 的 data 数组取 (event 名, 第二个参数原始 JSON)。
// 对照 Rust:arr.first() as_str + arr.get(1).cloned()。缺第二参 → null。
func sioEventArgs(raw json.RawMessage) (event string, arg json.RawMessage, ok bool) {
	if len(raw) == 0 {
		return "", nil, false
	}
	var arr []json.RawMessage
	if err := json.Unmarshal(raw, &arr); err != nil {
		return "", nil, false
	}
	if len(arr) == 0 {
		return "", nil, true // 空数组:event 空 → 调用方按 Ignore
	}
	if err := json.Unmarshal(arr[0], &event); err != nil {
		event = "" // 首元素非字符串 → 空 event
	}
	if len(arr) >= 2 {
		arg = arr[1]
	} else {
		arg = json.RawMessage("null")
	}
	return event, arg, true
}
