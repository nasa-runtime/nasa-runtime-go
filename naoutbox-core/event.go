// Package naoutbox_core 提供稳定事件身份、有界进程内Outbox、保序成功前缀投递、提交提示、归档收据确认及冻结路由、配额和保留策略候选。
// 进程退出可丢失待投事件；业务数据库原子性须由同源持久适配承担。
package naoutbox_core

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	SystemTenant    = "system"
	MaxPayloadBytes = 1 << 20
)

var (
	ErrInvalid     = errors.New("naoutbox: invalid configuration or event")
	ErrCapacity    = errors.New("naoutbox: capacity exhausted")
	ErrBusy        = errors.New("naoutbox: dispatch already active")
	ErrEntropy     = errors.New("naoutbox: event identity unavailable")
	ErrInterrupted = errors.New("naoutbox: dispatch interrupted")
)

// OutboxEvent保留跨重投不变的event_id，租户归因由写入入口确定，不从正文或聚合身份推导。
type OutboxEvent struct {
	EventID       string
	AggregateType string
	AggregateID   string
	EventType     string
	Payload       []byte
	Traceparent   *string
	Tenant        string
}

// OutboxWriter交付可失败的同步接纳合同；是否持久及是否同业务事务由具体实现明确声明。
type OutboxWriter interface {
	// Append 业务作用：同步接纳稳定事件并保留具体实现承担的后续责任。
	// 参数说明：
	// - ctx：原写入期限或明确的业务事务context。
	// - event：身份在全部重投中保持不变的事件。
	// 返回：nil只证明实现声明的接纳条件成立，不从此接口推断持久化或跨资源原子性。
	Append(ctx context.Context, event OutboxEvent) error
}

// NewOutboxEvent 业务作用：生成独立UUID事件身份并冻结正文，供同一事件的全部重投继续使用。
// 参数说明：
// - aggregateType：路由聚合类型，1至128字节。
// - aggregateID：分区归属身份，1至190字节，不能代替事件唯一身份。
// - eventType：业务事件类型，1至128字节。
// - payload：最多1MiB的业务编码字节，不解析或改写。
// 返回：system归因及空traceparent的独立事件；字段非法或随机来源失败不交付事件。
func NewOutboxEvent(aggregateType, aggregateID, eventType string, payload []byte) (OutboxEvent, error) {
	event := OutboxEvent{
		EventID:       "pending",
		AggregateType: aggregateType,
		AggregateID:   aggregateID,
		EventType:     eventType,
		Payload:       payload,
		Tenant:        SystemTenant,
	}
	if _, err := eventSize(event, MaxPayloadBytes); err != nil {
		observeConfiguration(false)
		return OutboxEvent{}, err
	}
	var id [16]byte
	if _, err := io.ReadFull(rand.Reader, id[:]); err != nil {
		observeEntropy(false)
		return OutboxEvent{}, ErrEntropy
	}
	id[6] = id[6]&0x0f | 0x40
	id[8] = id[8]&0x3f | 0x80
	encoded := hex.EncodeToString(id[:])
	event.EventID = encoded[:8] + "-" + encoded[8:12] + "-" + encoded[12:16] + "-" + encoded[16:20] + "-" + encoded[20:]
	observeEntropy(true)
	return cloneEvent(event), nil
}

// OutboxWriteContext只承载宿主已经认证的租户，构造本身不执行认证。
type OutboxWriteContext struct {
	tenant string
}

// NewOutboxWriteContext 业务作用：冻结受信入口提供的租户归因，不从消息内容接受自报身份。
// 参数说明：
// - tenant：已认证、1至256字节的UTF-8身份，不含控制字符。
// 返回：合法上下文；原样保留大小写、空格与Unicode字节，非法值返回ErrInvalid。
func NewOutboxWriteContext(tenant string) (OutboxWriteContext, error) {
	if !validTenant(tenant) {
		return OutboxWriteContext{}, ErrInvalid
	}
	return OutboxWriteContext{tenant: strings.Clone(tenant)}, nil
}

// Tenant 业务作用：向授权业务读取固定租户身份。
// 参数说明: 无。
// 返回：构造时保留的原身份；零值返回空串，不授予写入资格。
func (c OutboxWriteContext) Tenant() string {
	return c.tenant
}

// String 业务作用：避免默认诊断把受信租户身份写入普通日志。
// 参数说明: 无。
// 返回：固定上下文类型摘要，业务读取使用Tenant。
func (c OutboxWriteContext) String() string {
	return "naoutbox_core.OutboxWriteContext"
}

// GoString 业务作用：保持详细格式化不展开私有租户归因。
// 参数说明: 无。
// 返回：固定上下文类型摘要。
func (c OutboxWriteContext) GoString() string {
	return c.String()
}

// validTenant 业务作用：对齐受信租户的UTF-8、字节上限和控制字符边界。
// 参数说明：
// - tenant：未经改变的租户身份。
// 返回：非空且最多256字节、不含Unicode控制字符时true。
func validTenant(tenant string) bool {
	return validText(tenant, 256) && !strings.ContainsFunc(tenant, unicode.IsControl)
}

// validText 业务作用：限制元数据保留量并防止跨语言字符替换，不规范化业务身份。
// 参数说明：
// - value：原始元数据。
// - limit：该字段字节上限。
// 返回：非空、合法UTF-8、无NUL且未超限时true。
func validText(value string, limit int) bool {
	return value != "" && len(value) <= limit && utf8.ValidString(value) && !strings.ContainsRune(value, 0)
}

// eventSize 业务作用：在复制和接管前验证事件字段，给队列及在途批次计入相同保留预算。
// 参数说明：
// - event：已经确定租户归因的原事件。
// - payloadLimit：宿主冻结的正文上限。
// 返回：固定128字节加全部字段和正文的逻辑计费；字段或正文越界时ErrInvalid。
func eventSize(event OutboxEvent, payloadLimit int) (int64, error) {
	if !validText(event.EventID, 128) || !validText(event.AggregateType, 128) || !validText(event.AggregateID, 190) || !validText(event.EventType, 128) || !validTenant(event.Tenant) || len(event.Payload) > payloadLimit {
		return 0, ErrInvalid
	}
	size := 128 + len(event.EventID) + len(event.AggregateType) + len(event.AggregateID) + len(event.EventType) + len(event.Tenant) + len(event.Payload)
	if event.Traceparent != nil {
		if !validText(*event.Traceparent, 64) {
			return 0, ErrInvalid
		}
		size += len(*event.Traceparent)
	}
	return int64(size), nil
}

// ValidateEvent 业务作用：为存储和传输适配器共用完整事件字节边界，不推导租户权威或持久确认。
// 参数说明：
// - event：由调用入口已经确定Tenant的事件。
// - maxPayloadBytes：宿主冻结的0至1MiB正文上限。
// 返回：全部元数据和正文符合核心边界时nil，否则ErrInvalid；不复制、规范化或写入事件。
func ValidateEvent(event OutboxEvent, maxPayloadBytes int) error {
	if maxPayloadBytes < 0 || maxPayloadBytes > MaxPayloadBytes {
		return ErrInvalid
	}
	_, err := eventSize(event, maxPayloadBytes)
	return err
}

// cloneEvent 业务作用：隔离调用者、保留队列与发布端的可变正文和trace指针。
// 参数说明：
// - event：已验证且受预算约束的事件。
// 返回：字段字节不变的独立副本，不重新生成事件身份。
func cloneEvent(event OutboxEvent) OutboxEvent {
	event.EventID = strings.Clone(event.EventID)
	event.AggregateType = strings.Clone(event.AggregateType)
	event.AggregateID = strings.Clone(event.AggregateID)
	event.EventType = strings.Clone(event.EventType)
	event.Tenant = strings.Clone(event.Tenant)
	event.Payload = append([]byte(nil), event.Payload...)
	if event.Traceparent != nil {
		value := strings.Clone(*event.Traceparent)
		event.Traceparent = &value
	}
	return event
}
