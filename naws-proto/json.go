// ============================================================================
// ws/proto/json.go —— JSON_BYTES 模式（Mode=0）。
//
// 对照 Rust ws-proto/src/json.rs（其用 serde+serde_json 对齐 Java Jackson
// ObjectMapper + @JsonInclude(NON_EMPTY)）。要逐字节一致，必须满足：
//   ① 字段名 camelCase；
//   ② NON_EMPTY：null / 空字符串 / 空集合 一律省略；
//   ③ byte[] → JSON **有符号** 数字数组（Java byte 是 -128..127）；
//   ④ 紧凑输出（无空格）、非 ASCII 不转义（原样 UTF-8）；
//   ⑤ 字段顺序 = 结构声明顺序（serde / Jackson 默认即声明序）。
//
// 【为什么手写 JSON 拼装、不靠 encoding/json struct tag】
//   - Go 的 `omitempty` 对 *string 只省略 nil，**不省略空串 ""**；而 NON_EMPTY 要省略空串。
//   - Go 的 `encoding/json` 默认把 []byte 编成 **base64 字符串**；这里要的是有符号数字数组。
//   - encoding/json 默认 HTML 转义（< > &），且字段顺序虽按声明序但无法精细控空值规则。
// 因此出站手写一个有序、按 NON_EMPTY 规则取舍、对 byte[] 输出有符号数字的拼装器，
// 入站则用 encoding/json 解到一个 DTO（含自定义有符号字节类型）再回填结构。
//
// 【lossy】JSON_BYTES 归一化：Some(空) 与 None 编出相同（都省略），解码只能还原成 None/nil。
// 这是保真照搬 Rust 的行为，不修正。
// ============================================================================

package naws_proto

import (
	"bytes"
	"encoding/json"
	"strconv"
)

/* ============================== 出站：手写有序拼装 ============================== */

// jsonObj 顺序累积 JSON 对象字段，保证字段按声明序输出 + 紧凑无空格 + 非 ASCII 不转义。
type jsonObj struct {
	buf   bytes.Buffer
	first bool // 是否已写过字段（控制逗号）
}

func newJSONObj() *jsonObj {
	o := &jsonObj{first: true}
	o.buf.WriteByte('{')
	return o
}

// comma 在写下一个字段前补逗号（首字段不补）。
func (o *jsonObj) comma() {
	if o.first {
		o.first = false
	} else {
		o.buf.WriteByte(',')
	}
}

// writeKey 写 "name": （name 都是 ASCII camelCase 常量，直接加引号即可）。
func (o *jsonObj) writeKey(name string) {
	o.comma()
	o.buf.WriteByte('"')
	o.buf.WriteString(name)
	o.buf.WriteString(`":`)
}

// rawString 用 encoding/json 编码字符串值（正确转义引号/控制符），但关闭 HTML 转义，
// 使 < > & 与非 ASCII 原样输出（对齐 serde_json / Jackson 默认）。
func rawString(s string) []byte {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(s) // 字符串不会出错
	// Encoder.Encode 会追加一个换行符，去掉。
	out := b.Bytes()
	if n := len(out); n > 0 && out[n-1] == '\n' {
		out = out[:n-1]
	}
	return out
}

// putStr 写可空字符串字段：NON_EMPTY → nil 或空串省略。
func (o *jsonObj) putStr(name string, p *string) {
	if p == nil || *p == "" {
		return
	}
	o.writeKey(name)
	o.buf.Write(rawString(*p))
}

// putStrArray 写字符串数组字段：NON_EMPTY → nil 或空数组省略。
// 数组内 nil 元素编为 JSON null（对齐 Rust Vec<Option<String>> 的 None → null）。
func (o *jsonObj) putStrArray(name string, arr []*string) {
	if len(arr) == 0 {
		return
	}
	o.writeKey(name)
	o.buf.WriteByte('[')
	for i, e := range arr {
		if i > 0 {
			o.buf.WriteByte(',')
		}
		if e == nil {
			o.buf.WriteString("null")
		} else {
			o.buf.Write(rawString(*e))
		}
	}
	o.buf.WriteByte(']')
}

// putBytesSigned 写 byte[] 字段：NON_EMPTY → nil 或空省略；非空编为 **有符号** 数字数组。
// 每字节按 int8 输出（Go byte 是 0..255，强转 int8 得到 -128..127，对齐 Java byte）。
func (o *jsonObj) putBytesSigned(name string, b []byte) {
	if len(b) == 0 {
		return
	}
	o.writeKey(name)
	o.buf.WriteByte('[')
	for i, x := range b {
		if i > 0 {
			o.buf.WriteByte(',')
		}
		o.buf.WriteString(strconv.Itoa(int(int8(x)))) // 0..255 → -128..127
	}
	o.buf.WriteByte(']')
}

// putI64 写 primitive int64（恒输出，零值也输出——对齐 serde #[serde(default)] 无 skip）。
func (o *jsonObj) putI64(name string, v int64) {
	o.writeKey(name)
	o.buf.WriteString(strconv.FormatInt(v, 10))
}

// putBool 写 primitive bool（恒输出）。
func (o *jsonObj) putBool(name string, v bool) {
	o.writeKey(name)
	if v {
		o.buf.WriteString("true")
	} else {
		o.buf.WriteString("false")
	}
}

// done 收尾，返回完整 JSON 字节。
func (o *jsonObj) done() []byte {
	o.buf.WriteByte('}')
	return o.buf.Bytes()
}

// jsonEncode 把结构编为 JSON 字节（按结构声明序）。
func jsonEncode(v any) ([]byte, error) {
	switch t := v.(type) {
	case *Message:
		o := newJSONObj()
		o.putStrArray("events", t.Events)
		o.putStr("fromUid", t.FromUID)
		o.putStr("fromClient", t.FromClient)
		o.putStrArray("routers", t.Routers)
		o.putStr("group", t.Group)
		o.putStrArray("uids", t.UIDs)
		o.putStrArray("excludes", t.Excludes)
		o.putBytesSigned("payload", t.Payload)
		o.putI64("ackId", t.AckID)
		return o.done(), nil
	case *AuthRequest:
		o := newJSONObj()
		o.putStr("token", t.Token)
		o.putStr("endpoint", t.Endpoint)
		o.putStr("deviceId", t.DeviceID)
		o.putStr("version", t.Version)
		o.putStrArray("queryKeys", t.QueryKeys)
		o.putStrArray("queryValues", t.QueryValues)
		o.putStrArray("headerKeys", t.HeaderKeys)
		o.putStrArray("headerValues", t.HeaderValues)
		return o.done(), nil
	case *AuthResponse:
		o := newJSONObj()
		o.putBool("ok", t.OK)
		o.putStr("sessionId", t.SessionID)
		o.putStr("errMsg", t.ErrMsg)
		o.putI64("heartbeatTimeoutMs", t.HeartbeatTimeoutMs)
		return o.done(), nil
	case *CloseReason:
		o := newJSONObj()
		o.putI64("code", int64(t.Code))
		o.putStr("reason", t.Reason)
		return o.done(), nil
	case *ClusterEvent:
		o := newJSONObj()
		o.putStr("sourceNode", t.SourceNode)
		o.putI64("timestamp", t.Timestamp)
		o.putStr("traceId", t.TraceID)
		o.putI64("messageMode", int64(t.MessageMode))
		o.putBytesSigned("messageBytes", t.MessageBytes)
		o.putStrArray("targetNodes", t.TargetNodes)
		o.putStr("sourceIncarnation", t.SourceIncarnation)
		return o.done(), nil
	default:
		return nil, &JSONError{Msg: "unsupported type for json encode"}
	}
}

/* ============================== 入站：DTO + encoding/json ============================== */

// signedBytes 自定义 []byte 的 JSON 解码：接受有符号 i8 或无符号 u8 两种写法
// （-128..255），越界（256 / -129）立即报错，不静默截断（对照 Rust de_opt_bytes_signed）。
// 同时支持 JSON null（→ 解出 nil）。
type signedBytes []byte

func (s *signedBytes) UnmarshalJSON(data []byte) error {
	// null → nil
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		*s = nil
		return nil
	}
	var nums []int64
	if err := json.Unmarshal(data, &nums); err != nil {
		return err
	}
	out := make([]byte, 0, len(nums))
	for _, n := range nums {
		if n < -128 || n > 255 {
			return &JSONError{Msg: "byte value out of range: " + strconv.FormatInt(n, 10)}
		}
		out = append(out, byte(n)) // -128..-1 按补码回到 128..255
	}
	*s = out
	return nil
}

// 入站 DTO：字段全可空（指针/切片），用 encoding/json + camelCase tag 解析。
// 注意：入站不需要 NON_EMPTY（缺字段自然 nil），故直接用 struct tag 即可。
// 解析后回填到目标结构；空串/空数组会被还原（Go 无 lossy 入站问题，lossy 只在出站）。

type messageDTO struct {
	Events     []*string   `json:"events"`
	FromUID    *string     `json:"fromUid"`
	FromClient *string     `json:"fromClient"`
	Routers    []*string   `json:"routers"`
	Group      *string     `json:"group"`
	UIDs       []*string   `json:"uids"`
	Excludes   []*string   `json:"excludes"`
	Payload    signedBytes `json:"payload"`
	AckID      int64       `json:"ackId"`
}

type authRequestDTO struct {
	Token        *string   `json:"token"`
	Endpoint     *string   `json:"endpoint"`
	DeviceID     *string   `json:"deviceId"`
	Version      *string   `json:"version"`
	QueryKeys    []*string `json:"queryKeys"`
	QueryValues  []*string `json:"queryValues"`
	HeaderKeys   []*string `json:"headerKeys"`
	HeaderValues []*string `json:"headerValues"`
}

type authResponseDTO struct {
	OK                 bool    `json:"ok"`
	SessionID          *string `json:"sessionId"`
	ErrMsg             *string `json:"errMsg"`
	HeartbeatTimeoutMs int64   `json:"heartbeatTimeoutMs"`
}

type closeReasonDTO struct {
	Code   int32   `json:"code"`
	Reason *string `json:"reason"`
}

type clusterEventDTO struct {
	SourceNode        *string     `json:"sourceNode"`
	Timestamp         int64       `json:"timestamp"`
	TraceID           *string     `json:"traceId"`
	MessageMode       int8        `json:"messageMode"`
	MessageBytes      signedBytes `json:"messageBytes"`
	TargetNodes       []*string   `json:"targetNodes"`
	SourceIncarnation *string     `json:"sourceIncarnation"`
}

// jsonDecode 把 JSON 字节解到目标结构（指针）。对照 Rust json_from_slice。
func jsonDecode(data []byte, v any) error {
	switch t := v.(type) {
	case *Message:
		var d messageDTO
		if err := json.Unmarshal(data, &d); err != nil {
			return &JSONError{Msg: err.Error()}
		}
		*t = Message{
			Events:     d.Events,
			FromUID:    d.FromUID,
			FromClient: d.FromClient,
			Routers:    d.Routers,
			Group:      d.Group,
			UIDs:       d.UIDs,
			Excludes:   d.Excludes,
			Payload:    []byte(d.Payload),
			AckID:      d.AckID,
		}
		return nil
	case *AuthRequest:
		var d authRequestDTO
		if err := json.Unmarshal(data, &d); err != nil {
			return &JSONError{Msg: err.Error()}
		}
		*t = AuthRequest{
			Token:        d.Token,
			Endpoint:     d.Endpoint,
			DeviceID:     d.DeviceID,
			Version:      d.Version,
			QueryKeys:    d.QueryKeys,
			QueryValues:  d.QueryValues,
			HeaderKeys:   d.HeaderKeys,
			HeaderValues: d.HeaderValues,
		}
		return nil
	case *AuthResponse:
		var d authResponseDTO
		if err := json.Unmarshal(data, &d); err != nil {
			return &JSONError{Msg: err.Error()}
		}
		*t = AuthResponse{
			OK:                 d.OK,
			SessionID:          d.SessionID,
			ErrMsg:             d.ErrMsg,
			HeartbeatTimeoutMs: d.HeartbeatTimeoutMs,
		}
		return nil
	case *CloseReason:
		var d closeReasonDTO
		if err := json.Unmarshal(data, &d); err != nil {
			return &JSONError{Msg: err.Error()}
		}
		*t = CloseReason{Code: d.Code, Reason: d.Reason}
		return nil
	case *ClusterEvent:
		var d clusterEventDTO
		if err := json.Unmarshal(data, &d); err != nil {
			return &JSONError{Msg: err.Error()}
		}
		*t = ClusterEvent{
			SourceNode:        d.SourceNode,
			Timestamp:         d.Timestamp,
			TraceID:           d.TraceID,
			MessageMode:       d.MessageMode,
			MessageBytes:      []byte(d.MessageBytes),
			TargetNodes:       d.TargetNodes,
			SourceIncarnation: d.SourceIncarnation,
		}
		return nil
	default:
		return &JSONError{Msg: "unsupported type for json decode"}
	}
}
