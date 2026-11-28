package kafka

import (
	"context"

	"nasa/nafka"
)

// Publisher 在固定物理 Kafka lane 上发布长连接原文，资源由该 lane 的来源持有。
type Publisher struct {
	lane   *nafka.ProducerLane
	policy *HeaderPolicy
}

// PushRecord 是 data 主题上待发送的原始业务消息，Key 仅用于 Kafka 分区。
type PushRecord struct {
	Topic string
	Key   []byte
	Value []byte
	Route PushRoute
}

// NewPublisher 业务作用：为出站数据固定生产通道及其路由校验规则。
// 参数说明：
// - lane：应用显式指定的数据生产通道。
// - policy：与消费端一致的路由头规则。
// 返回：可并发使用的发布句柄。缺少通道或未初始化规则时拒绝，不发起 broker 操作。
func NewPublisher(lane *nafka.ProducerLane, policy *HeaderPolicy) (*Publisher, error) {
	if lane == nil || policy == nil || policy.maxHeaders == 0 {
		return nil, ErrHeaderConfig
	}
	return &Publisher{
		lane:   lane,
		policy: policy,
	}, nil
}

// NewRecord 业务作用：为本发布器创建使用默认模式的待投递记录。
// 参数说明：
// - topic：目标 data 主题，须属于创建通道的来源。
// - payload：原始业务正文，在 Submit 返回前由调用方保持稳定。
// 返回：可填写客户端事件和目标的记录，直接引用传入正文，尚未提交。
func (p *Publisher) NewRecord(topic string, payload []byte) PushRecord {
	record := PushRecord{
		Topic: topic,
		Value: payload,
	}
	if p != nil && p.policy != nil {
		record.Route.MessageMode = p.policy.defaultMode
	}
	return record
}

// Submit 业务作用：将已验证的 socket 原文交给指定的有界 Kafka 生产通道。
// 参数说明：
// - ctx：本次生产准入的上下文。
// - record：待发送主题、原始正文及路由声明，调用返回前保持字段及字节稳定。
// 返回：生产者接管成功后的收据。路由含歧义、Kafka null、超额或通道拒绝时没有收据。
func (p *Publisher) Submit(ctx context.Context, record PushRecord) (*nafka.Receipt, error) {
	if p == nil || p.lane == nil {
		return nil, nafka.ErrClosed
	}
	if ctx == nil {
		return nil, nafka.ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if record.Value == nil {
		return nil, nafka.ErrRecord
	}
	headers, err := p.policy.encodePushHeaders(record.Route)
	if err != nil {
		return nil, err
	}
	// 完整路由、模式及身份通过核对后才交给原 lane，避免部分声明进入 Kafka。
	return p.lane.Submit(ctx, nafka.Record{
		Topic:   record.Topic,
		Event:   PushEvent,
		Key:     record.Key,
		Value:   record.Value,
		Headers: headers,
	})
}

// Publish 业务作用：提交原文并等待指定 Kafka 通道的实际 broker 回执。
// 参数说明：
// - ctx：生产准入及等待回执的总范围。
// - record：待发送原文与路由。
// 返回：收到确认时给出实际 topic、分区和 offset。等待取消后原通道仍负责已经接管的记录。
func (p *Publisher) Publish(ctx context.Context, record PushRecord) (nafka.Delivery, error) {
	receipt, err := p.Submit(ctx, record)
	if err != nil {
		return nafka.Delivery{}, err
	}
	return receipt.Wait(ctx)
}

// encodePushHeaders 业务作用：按固定顺序生成 data 路由头，保持原始业务正文和 Kafka key 独立。
// 参数说明：
// - route：业务指定的事件、目标、模式和来源。
// 返回：全量有效头或明确拒绝，预算含固定的模式和布局头，未接管任何远端投递。
func (p *HeaderPolicy) encodePushHeaders(route PushRoute) ([]nafka.Header, error) {
	// 同时指定群组和用户的发布意图有歧义，必须由调用方作出选择。
	if len(route.Events) == 0 || !route.hasTarget() || route.Group != "" && len(route.UIDs) != 0 ||
		!p.allowsMode(route.MessageMode) {
		return nil, ErrHeader
	}
	// 先约束原始代际文本，避免解析任意长度的前导零后才执行出站额度。
	if len(route.SourceIncarnation) > p.maxHeaderBytes {
		return nil, ErrHeaderLimit
	}
	incarnation, err := p.normalizeIdentity(route.SourceNode, route.SourceIncarnation)
	if err != nil {
		return nil, err
	}
	budget := headerBudget{
		fields: p.maxHeaders,
		bytes:  p.maxHeaderBytes,
	}
	var headers []nafka.Header
	// 先消耗单条路由额度再增加头，拒绝超限输入时也不能构造越界的暂存列表。
	addHeader := func(name, value string) error {
		if !budget.reserve(name, len(value)) {
			return ErrHeaderLimit
		}
		if !validHeaderValue(value) {
			return ErrHeader
		}
		headers = append(headers, nafka.Header{
			Name:  name,
			Value: []byte(value),
		})
		return nil
	}
	for _, field := range []struct {
		name   string
		values []string
	}{
		{
			name:   HeaderEvent,
			values: route.Events,
		},
		{
			name:   HeaderRouter,
			values: route.Routers,
		},
		{
			name:   HeaderUID,
			values: route.UIDs,
		},
		{
			name:   HeaderExcludeUID,
			values: route.ExcludeUIDs,
		},
		{
			name:   HeaderTargetNode,
			values: route.TargetNodes,
		},
	} {
		for _, value := range field.values {
			if err := addHeader(field.name, value); err != nil {
				return nil, err
			}
		}
	}
	for _, field := range []struct {
		name  string
		value string
	}{
		{
			name:  HeaderGroup,
			value: route.Group,
		},
		{
			name:  HeaderFromUID,
			value: route.FromUID,
		},
		{
			name:  HeaderFromClient,
			value: route.FromClient,
		},
		{
			name:  HeaderSourceNode,
			value: route.SourceNode,
		},
		{
			name:  HeaderSourceIncarnation,
			value: incarnation,
		},
		{
			name:  HeaderSinkID,
			value: route.SinkID,
		},
		{
			name:  HeaderMessageMode,
			value: messageModeNames[route.MessageMode],
		},
		{
			name:  HeaderPayloadLayout,
			value: PayloadLayoutRaw,
		},
	} {
		if field.value != "" {
			if err := addHeader(field.name, field.value); err != nil {
				return nil, err
			}
		}
	}
	return headers, nil
}
