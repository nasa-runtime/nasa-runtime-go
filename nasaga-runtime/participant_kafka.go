package nasaga_runtime

import (
	"context"
	"errors"
	"regexp"
	"slices"
	"time"

	"nasa/nafka"
	outbox "nasa/naoutbox-core"
	"nasa/natelemetry"
)

var participantKafkaTopic = regexp.MustCompile("^[a-zA-Z0-9._-]{1,249}$")

type KafkaCommandOptions struct {
	Group       string
	Routes      map[string]ParticipantCommandRoute
	MaxAttempts uint32
	Backoff     time.Duration
	DeadLetter  nafka.DeadLetterConfig
}

// StartKafkaCommands 业务作用：冻结专属主题的命令路由并启动按分区有序的手动确认组。
// 参数说明：
// - source：已经由宿主配置主题权限的 Kafka 来源。
// - options：组名、受信路由、普通失败预算与死信位置。
// 返回：成功时由调用方驱动 DispatchNext 和 Commit 并负责关闭，配置无效时不开始消费。
func StartKafkaCommands(source *nafka.Source, options KafkaCommandOptions) (*nafka.ConsumerGroup, error) {
	if source == nil || len(options.Routes) == 0 || options.MaxAttempts == 0 || nafka.ValidateConsumerGroup(options.Group) != nil {
		return nil, ErrParticipantExecutionConfig
	}
	cfg := nafka.ConsumerConfig{
		Group: options.Group,
		Start: nafka.ConsumerEarliest,
		Retry: &nafka.ConsumerRetryConfig{
			MaxAttempts:            options.MaxAttempts,
			Backoff:                options.Backoff,
			DeadLetterOnExhaustion: true,
		},
		DeadLetter:    &options.DeadLetter,
		Unmatched:     nafka.ConsumerRecordDeadLetter,
		InvalidRecord: nafka.ConsumerRecordDeadLetter,
		Tombstones:    nafka.ConsumerTombstoneDeadLetter,
	}
	for topic, binding := range options.Routes {
		// 路由在开始订阅前冻结，运行中修改输入映射不能改变受信来源。
		if !binding.valid() {
			return nil, ErrParticipantExecutionConfig
		}
		route, err := nafka.NewPassthroughConsumerRoute(topic, participantCommandType, binding.consumeKafka)
		if err != nil {
			return nil, err
		}
		manual, err := route.WithAckMode(nafka.ConsumerAckManual)
		if err != nil {
			return nil, err
		}
		cfg.Topics = append(cfg.Topics, topic)
		cfg.Routes = append(cfg.Routes, manual)
	}
	slices.Sort(cfg.Topics)
	return source.StartConsumer(cfg)
}

// consumeKafka 业务作用：将本地事务结局转换为原分区的确认、延期或隔离责任。
// 参数说明：
// - ctx：本次分配资格和处理期限。
// - record：已匹配主题与命令事件的 Kafka 原记录。
// 返回：手动确认完成或明确的处理分类，死信未持久化时不得推进原位点。
func (r ParticipantCommandRoute) consumeKafka(ctx context.Context, record nafka.ConsumerRecord) error {
	trace, _ := record.TraceContext()
	outcome, err := r.deliver(ctx, record.Value, "", trace.Traceparent())
	switch {
	case errors.Is(err, ErrParticipantExecutionContract):
		return nafka.ErrConsumerRequestDeadLetter
	case errors.Is(err, errParticipantRolledBack):
		return nafka.ErrConsumerHandler
	case err != nil || (outcome != ParticipantDeliveryCommitted && outcome != ParticipantDeliveryDuplicate):
		// 租约暂失、提交未确认等状态不占普通预算，保留原始分区顺序。
		return nafka.ErrConsumerDeferred
	}
	// 提交与确认之间失权时只能再次交付原命令，由原 Inbox 吸收重复。
	if record.Acknowledge() != nil {
		return nafka.ErrConsumerDeferred
	}
	return nil
}

type KafkaResultPublisher struct {
	lane  *nafka.ProducerLane
	topic string
}

// NewKafkaResultPublisher 业务作用：为参与方结果固定协调端订阅的专属 Kafka 主题。
// 参数说明：
// - lane：由宿主持有的发布通道。
// - topic：本参与方拥有写权限的结果主题。
// 返回：成功返回可交给 Outbox 的发布器，空通道或非法主题返回配置错误。
func NewKafkaResultPublisher(lane *nafka.ProducerLane, topic string) (*KafkaResultPublisher, error) {
	if lane == nil || !participantKafkaTopic.MatchString(topic) || topic == "." || topic == ".." {
		return nil, ErrParticipantExecutionConfig
	}
	return &KafkaResultPublisher{
		lane:  lane,
		topic: topic,
	}, nil
}

// Publish 业务作用：将已复验的结果原文按 Saga 标识分区，等待 Kafka 的持久写入回执。
// 参数说明：
// - ctx：调度轮次的发送与等待期限。
// - event：原参与方 Outbox 中的结果事件。
// 返回：仅 broker 确认后成功，合同损坏时终止，缺回执时保留同一事件重投。
func (p *KafkaResultPublisher) Publish(ctx context.Context, event outbox.OutboxEvent) error {
	if p == nil || p.lane == nil || ctx == nil {
		return outbox.NewTransientPublishError(ErrParticipantExecutionConfig)
	}
	result, trace, err := readParticipantResultEvent(event)
	if err != nil {
		return outbox.NewTerminalPublishError(err)
	}
	// 只传播原持久事件的链路，禁止借用后台派发线程的上下文。
	parent, _ := natelemetry.ParseTraceparent(trace)
	receipt, err := p.lane.Submit(natelemetry.WithTraceContext(ctx, parent), nafka.Record{
		Topic: p.topic,
		Event: participantResultType,
		Key:   []byte(result.identity.SagaID),
		Value: result.body,
	})
	if err == nil {
		_, err = receipt.Wait(ctx)
	}
	if err != nil {
		return outbox.NewTransientPublishError(err)
	}
	return nil
}
