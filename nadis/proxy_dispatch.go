package nadis

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"time"

	jsonv2 "github.com/go-json-experiment/json"
	"github.com/redis/go-redis/v9"
)

// ProxyMessage 保留当前批次内原 Redis 条目 ID 和待解码的业务 JSON。
type ProxyMessage struct {
	ID   string
	Data json.RawMessage
}

// ProxyHandler 处理同一主题和事件的一个批次，返回需要留在 PEL 的失败 ID。
type ProxyHandler func(context.Context, []ProxyMessage) []string

type proxyDelivery struct {
	entry    StreamEntry
	envelope proxyEnvelope
	failure  string
}

// TypedProxyHandler 业务作用：分别解码共享组批次内的每份数据，并调用业务处理解码成功的子集。
// 参数说明：
// - handler：当前路由的类型化处理器，整个已交付子集成功时返回 nil。
// 返回：失败 ID 作为待重投责任。单项编解码异常只保留该项，回调失败则保留已交付子集。
func TypedProxyHandler[T any](handler func(context.Context, []T) error) ProxyHandler {
	if handler == nil {
		return nil
	}
	return func(ctx context.Context, messages []ProxyMessage) []string {
		decoded := make([]T, 0, len(messages))
		good := make([]string, 0, len(messages))
		var failed []string
		for _, message := range messages {
			value, valid := decodeProxyPayload[T](message.Data)
			if !valid {
				failed = append(failed, message.ID)
			} else {
				decoded = append(decoded, value)
				good = append(good, message.ID)
			}
		}
		if len(decoded) != 0 && (ctx.Err() != nil || handler(ctx, decoded) != nil) {
			failed = append(failed, good...)
		}
		return failed
	}
}

// decodeProxyPayload 业务作用：隔离自定义解码异常，使该条消息保留重投且不污染同桶其它正文。
// 参数说明：
// - raw：一个已分发的业务 JSON 值。
// 返回：成功解码的数据和完成证据，失效类型或异常返回 false。
func decodeProxyPayload[T any](raw json.RawMessage) (value T, valid bool) {
	defer func() {
		_ = recover()
	}()
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) && !streamNullable(&value) {
		return value, false
	}
	valid = json.Unmarshal(raw, &value) == nil
	return value, valid
}

// decodeProxyDelivery 业务作用：为一个真实条目取得唯一 data 信封，保留无法处理的物理字段供毒消息裁决。
// 参数说明：
// - entry：通过来源、身份和字段结构复验的原 Redis 条目。
// 返回：可交付的信封或固定失败原因。解析异常条目不会进入业务。
func decodeProxyDelivery(entry StreamEntry) proxyDelivery {
	delivery := proxyDelivery{entry: entry}
	var raw []byte
	found := false
	for _, field := range entry.Fields {
		if field.Event != "data" {
			continue
		}
		if found {
			delivery.failure = "存在多个 data 字段"
			return delivery
		}
		raw = field.Raw
		found = true
	}
	if !found {
		delivery.failure = "缺少 data 字段"
		return delivery
	}
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || raw[0] != '{' || jsonv2.Unmarshal(raw, &delivery.envelope) != nil {
		delivery.failure = "信封无法解码"
		return delivery
	}
	if len(delivery.envelope.Data) == 0 {
		delivery.envelope.Data = []byte("null")
	}
	return delivery
}

// consumeNew 业务作用：按固定共享组竞争读取新消息，停机关闭新轮次但等待已受理的轮次。
// 参数说明：
// - consumer：本消费任务的独立 Redis 名称。
// 返回：原关闭信号到达并且已受理读取、处理与确认退出以后结束。
func (p *RunningProxy) consumeNew(consumer string) {
	for {
		p.mu.Lock()
		open := !p.progress.Closing
		p.mu.Unlock()
		if !open {
			return
		}
		// 当前轮次的 PEL 领取可能已经发生。保留该轮实际回执，停机只阻止下一次接纳。
		node, cluster, err := streamNode(p.work, p.source, p.stream)
		if err != nil {
			if !p.waitPollError() {
				return
			}
			continue
		}
		rows, err := readStreamRecordsWith(p.work, node, cluster, p.stream, ">", p.config.BatchSize, 0, p.group, consumer, true)
		if err != nil {
			if !p.waitPollError() {
				return
			}
			continue
		}
		if len(rows) != 0 {
			p.processDeliveries(node, cluster, rows)
		} else if !p.waitProxyPoll(p.config.PollIdle) {
			return
		}
	}
}

// waitPollError 业务作用：记录无法证明领取结果的原调用并退避，避免空转或当成真实空轮。
// 参数说明：无。
// 返回：仍可继续领取时为 true。
func (p *RunningProxy) waitPollError() bool {
	p.mu.Lock()
	p.progress.ReadFailures++
	p.mu.Unlock()
	return p.waitProxyPoll(200 * time.Millisecond)
}

// waitProxyPoll 业务作用：在空轮或者故障后等待下一次领取，同时响应原准入关闭。
// 参数说明：
// - interval：空轮等待或错误退避长度。
// 返回：等待结束且仍可领取时为 true。
func (p *RunningProxy) waitProxyPoll(interval time.Duration) bool {
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-p.closing:
		return false
	case <-timer.C:
		return true
	}
}

// processDeliveries 业务作用：处理当前完整收到的共享组记录，只确认具备真实结束证据的条目。
// 参数说明：
// - node：负责本轮物理操作的原 Redis 客户端。
// - cluster：可选原路由来源。
// - rows：已经完整复验的条目。
// 返回：完成本轮本地责任，未确认的条目留待原 PEL 处理。
func (p *RunningProxy) processDeliveries(node redis.UniversalClient, cluster *redis.ClusterClient, rows []StreamEntry) {
	p.mu.Lock()
	p.progress.Fetched += uint64(len(rows))
	p.mu.Unlock()
	if p.work.Err() != nil {
		return
	}
	buckets := make(map[ProxyRoute][]ProxyMessage)
	ack := make([]any, 0, 3+len(rows))
	ack = append(ack, "XACK", p.stream, p.group)
	for _, row := range rows {
		delivery := decodeProxyDelivery(row)
		if delivery.failure != "" {
			if p.config.Poison != ProxyPoisonDLQ {
				ack = append(ack, delivery.entry.ID)
			}
			continue
		}
		route := ProxyRoute{
			Topic: delivery.envelope.Topic,
			Event: delivery.envelope.Event,
		}
		buckets[route] = append(buckets[route], ProxyMessage{
			ID:   delivery.entry.ID,
			Data: json.RawMessage(delivery.envelope.Data),
		})
	}
	for route, messages := range buckets {
		if p.work.Err() != nil {
			return
		}
		failed := p.dispatchProxyBucket(route, messages)
		for _, item := range messages {
			if _, retry := failed[item.ID]; !retry {
				ack = append(ack, item.ID)
			}
		}
	}
	if len(ack) > 3 && p.work.Err() == nil {
		// 仅确认成功或按明确策略丢弃的身份。回执未知不推断这些记录已经移出 PEL。
		count, err := ackStreamOnNode(p.work, node, cluster, ack)
		p.mu.Lock()
		if err != nil {
			p.progress.AckFailures++
		}
		p.progress.Acknowledged += count
		p.mu.Unlock()
	}
	if p.work.Err() == nil {
		p.mu.Lock()
		p.progress.Completed += uint64(len(rows))
		p.mu.Unlock()
	}
}

// dispatchProxyBucket 业务作用：调用同一主题和事件的实际处理器，保留未经完成的 ID。
// 参数说明：
// - route：原信封主题和事件。
// - messages：当前批次同一路由的实际记录。
// 返回：失败身份集合。未注册、异常或超时按策略保留，已开始回调仍要等待真正返回。
func (p *RunningProxy) dispatchProxyBucket(route ProxyRoute, messages []ProxyMessage) map[string]struct{} {
	all := make(map[string]struct{}, len(messages))
	for _, message := range messages {
		all[message.ID] = struct{}{}
	}
	handler := p.handlers[route]
	if handler == nil {
		if p.config.RequeueUnregistered {
			return all
		}
		return nil
	}
	ctx, cancel := context.WithTimeout(p.work, p.config.HandlerTimeout)
	defer cancel()
	result := make(chan map[string]struct{}, 1)
	go func() {
		failed := all
		defer func() {
			_ = recover()
			result <- failed
		}()
		if ctx.Err() != nil {
			return
		}
		// 交付的记录可以由业务重排或修改，裁决仍按原身份集合。
		rejected := handler(ctx, slices.Clone(messages))
		if ctx.Err() != nil {
			return
		}
		ids := make(map[string]struct{}, len(rejected))
		for _, id := range rejected {
			if _, exists := all[id]; !exists {
				return
			}
			ids[id] = struct{}{}
		}
		failed = ids
	}()
	return <-result
}
