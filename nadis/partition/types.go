package partition

import (
	"context"
	"encoding/json"
)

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

// decodeEnvelope 业务作用: 读取跨语言 Stream 信封，并统一缺失和 null 字段的默认值。
// 参数说明:
//   - body: Redis Stream data 字段的 JSON 正文。
//
// 返回: 成功返回信封；字段类型或 JSON 无效时返回解码错误，不发布部分解析结果。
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
	e := Envelope{
		Data:        tmp.Data,
		Passthrough: tmp.Passthrough,
	}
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

// Handler 业务作用: 处理同一 topic/event 的消息桶，返回失败 ID 子集，空表示整桶成功。
// 参数说明:
//   - ctx: 单桶执行期限和分区任期取消信号，回调必须协作收尾。
//   - items: 消息 ID 与 JSON 正文，回调不得保留或并发修改，也不得派生未等待的副作用任务。
//
// 返回: 有效失败子集留 PEL 重投；panic、Goexit、超时、取消或返回非输入 ID 时整桶失败。
// 执行期限不强杀 goroutine，实际退出前仍持有批次额度，同分区后续业务不得进入。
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
