package partition

import (
	"context"
	"encoding/json"
)

// types.go —— 事件信封 / 批记录 / handler 形态（对照 Rust mod.rs §三/§四）。

// Envelope stream 消息体（写入 entry 的 data field；对照 Java PooledEvtData / Rust Envelope）。
// **标准 JSON**——任意语言写出的 {topic,event,data,passthrough} 与本结构逐字段互通。
// 反序列化容忍 null / 缺省（topic/event 缺省或 null → ""；data 缺省或 null → null；
// passthrough 缺省或 null → nil）。序列化输出纯标准 JSON（passthrough 为 nil 时省略）。
type Envelope struct {
	Topic       string          `json:"topic"`
	Event       string          `json:"event"`
	Data        json.RawMessage `json:"data,omitempty"`
	Passthrough json.RawMessage `json:"passthrough,omitempty"`
}

// decodeEnvelope 解析信封，把 topic/event 的显式 null 归一成 ""（Go 的 json 对 string 字段
// 遇到 null 会报错，故用中间结构 + 指针容忍 null）。对照 Rust de_null_as_default。
func decodeEnvelope(body []byte) (Envelope, error) {
	var tmp struct {
		Topic       *string         `json:"topic"`
		Event       *string         `json:"event"`
		Data        json.RawMessage `json:"data"`
		Passthrough json.RawMessage `json:"passthrough"`
	}
	if err := json.Unmarshal(body, &tmp); err != nil {
		return Envelope{}, errCodec("信封解码失败: %v", err)
	}
	e := Envelope{Data: tmp.Data, Passthrough: tmp.Passthrough}
	if tmp.Topic != nil {
		e.Topic = *tmp.Topic
	}
	if tmp.Event != nil {
		e.Event = *tmp.Event
	}
	// "null" 字面值归一为缺省（与 Rust 一致）。
	if string(e.Data) == "null" {
		e.Data = nil
	}
	if string(e.Passthrough) == "null" {
		e.Passthrough = nil
	}
	return e, nil
}

// record 一条 stream 记录：(entry_id, data body 原文)。
type record struct {
	id   string
	body []byte
}

// Handler 业务处置回调（对照 Rust ErasedHandler / register 的注册闭包）。
// 输入：一批 (entry_id, data JSON 原文)；返回**失败的 entry_id 子集**（空 = 全部成功）。
// 坏 data / 处理失败 / panic 只让相关 ID 进重投，不连坐整批（panic 由 worker 外层 recover 兜底）。
type Handler func(ctx context.Context, items []HandlerItem) []string

// HandlerItem 交给 handler 的单条消息。
type HandlerItem struct {
	// ID stream entry ID。
	ID string
	// Data 业务数据 JSON 原文（handler 自行按需反序列化）。
	Data json.RawMessage
}

// handlerKey (topic, event) 路由键。
type handlerKey struct {
	topic string
	event string
}
