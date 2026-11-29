package nafka

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

var (
	ErrDeadLetterDisabled = errors.New("Kafka dead-letter routing is not configured")
	ErrDeadLetterBusy     = errors.New("Kafka consumer already owns a dead-letter delivery")
)

// DeadLetterConfig 固定死信目标后缀、生产 lane 和原文证据的持有额度。
type DeadLetterConfig struct {
	Suffix           string
	Lane             string
	MaxEvidenceBytes int
}

// EvidenceLimit 业务作用：确认单个组接管的死信证据至少覆盖原消费缓冲的准入容量。
// 参数说明：
// - consumerBytes：当前组实际生效的消费缓冲字节上限。
// 返回：生效的单组证据容量。未明确设置时沿用消费缓冲，证据不足或超过可接管上限时拒绝。
func (c DeadLetterConfig) EvidenceLimit(consumerBytes int) (int, error) {
	limit := c.MaxEvidenceBytes
	if limit == 0 {
		limit = consumerBytes
	}
	if consumerBytes < 1 || limit < consumerBytes || limit > maxCommittedPageBytes {
		return 0, ErrConfig
	}
	return limit, nil
}

type deadLetterPlan struct {
	suffix string
	lane   *producerState
	limit  int
}

// DeadLetterReason 是写入死信的有限业务结果类别。
type DeadLetterReason string

const (
	DeadLetterInvalidRecord    DeadLetterReason = "invalid-record"
	DeadLetterUnmatched        DeadLetterReason = "unmatched-event"
	DeadLetterHandlerFailed    DeadLetterReason = "handler-failed"
	DeadLetterHandlerRequested DeadLetterReason = "handler-requested"
	DeadLetterTombstone        DeadLetterReason = "Tombstone"
)

// DeadLetterOutcome 保留实际目标回执及其对应的源本地确认。
type DeadLetterOutcome struct {
	Delivery           Delivery
	SourceAcknowledged bool
}

// DeadLetterReceipt 等待原 owner 接管的物理死信与源记录确认结果。
type DeadLetterReceipt struct {
	work *deadLetterWork
}

type deadLetterWork struct {
	origin    *processingReceipt
	target    string
	reason    DeadLetterReason
	attempt   uint32
	automatic bool
	done      chan struct{}
	result    DeadLetterOutcome
	err       error
}

// freezeDeadLetter 业务作用：在创建消费者前固定同一来源的死信范围、真实确认 lane 与证据额度。
// 参数说明：
// - lanes：来源自己的冻结生产 lane。
// - consumer：组的已经校验的订阅和死信选项。
// - topics：同一来源配置的允许主题。
// 返回：不跨来源且非递归的死信计划；无配置时返回 nil。
func freezeDeadLetter(lanes map[string]*Producer, consumer ConsumerConfig, topics map[string]struct{}) (*deadLetterPlan, error) {
	if consumer.DeadLetter == nil {
		return nil, nil
	}
	options := *consumer.DeadLetter
	if options.Suffix == "" {
		options.Suffix = ".DLT"
	}
	if options.Lane == "" {
		options.Lane = DefaultLane
	}
	lane := lanes[options.Lane]
	if lane == nil {
		return nil, ErrLane
	}
	limit, err := options.EvidenceLimit(consumer.MaxBytes)
	if err != nil {
		return nil, err
	}
	if err := validateDeadLetterTopics(consumer.Topics, topics, options.Suffix); err != nil {
		return nil, err
	}
	return &deadLetterPlan{
		suffix: options.Suffix,
		lane:   lane.state,
		limit:  limit,
	}, nil
}

// validateDeadLetterTopics 业务作用：避免启动或替换订阅时把死信目标接回同一组，保证各来源都能按原策略处置。
// 参数说明：
// - requested：本轮提出的源主题。
// - allowed：原 Kafka 来源已经允许的主题。
// - suffix：此组冻结的死信后缀。
// 返回：每个来源都有允许且非递归的目标时成功，否则拒绝整组主题。
func validateDeadLetterTopics(requested []string, allowed map[string]struct{}, suffix string) error {
	for _, topic := range requested {
		if strings.HasSuffix(topic, suffix) {
			// 死信主题不能回到同一死信流程，避免失败环路无限追加记录。
			return ErrConfig
		}
		if _, ok := allowed[topic+suffix]; !ok {
			return ErrConfig
		}
	}
	return nil
}

// SendDeadLetter 业务作用：从当前分配保有的原始 Kafka 记录发布持久死信。
// 参数说明：
// - ctx：本次接管前的等待范围；实际发布之后的物理责任继续保留。
// - record：该组交付但尚未确认的原记录凭据。
// - reason：有限的失败类型，业务正文不进入原因字段。
// 返回：一次独立死信收据；仍在回调、已经确认、失权、存在更早的必需批死信或配置不准许时拒绝。
func (g *ConsumerGroup) SendDeadLetter(ctx context.Context, record ConsumerRecord, reason DeadLetterReason) (*DeadLetterReceipt, error) {
	if g == nil || g.state == nil {
		return nil, ErrClosed
	}
	if ctx == nil || reason != DeadLetterInvalidRecord && reason != DeadLetterUnmatched &&
		reason != DeadLetterHandlerFailed && reason != DeadLetterHandlerRequested && reason != DeadLetterTombstone {
		return nil, ErrConfig
	}
	s := g.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.admitDeadLetter(ctx, record, reason, false)
}

// admitDeadLetter 业务作用：在组锁内为原记录接管唯一死信工作，并冻结调用方可以使用的处理权。
// 参数说明：
// - ctx：进入实际死信投递前的期限。
// - record：当前分配保有的原记录凭据。
// - reason：本次死信的脱敏原因。
// - automatic：是否由仍持有原凭据的类型化派发处理重试终态。
// 返回：接管成功后的独立收据，或确切的拒绝原因。
func (s *consumerState) admitDeadLetter(ctx context.Context, record ConsumerRecord, reason DeadLetterReason, automatic bool) (*DeadLetterReceipt, error) {
	if s.closing || s.source.admission.Load() {
		return nil, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.deadLetter == nil {
		return nil, ErrDeadLetterDisabled
	}
	origin := s.currentReceipt(record)
	if origin == nil || origin.acknowledged || origin.raw == nil {
		return nil, ErrConsumerAssignment
	}
	if origin.dispatching != automatic {
		// 外部调用不能把进行中的回调误判为终态。自动路径必须仍持有原凭据。
		return nil, ErrConsumerHandling
	}
	if origin.topicID == [16]byte{} {
		return nil, ErrReadIdentity
	}
	if s.deadLetterJob != nil {
		return nil, ErrDeadLetterBusy
	}
	if s.batchPrefetch != 0 && !automatic {
		for pending, required := range s.dispatchBlocked[origin.partition] {
			if required && pending.offset < origin.offset {
				// 先解开批处理中较早的必需位置，避免人工接续打乱同分区实际死信顺序。
				return nil, ErrConsumerDeadLetterRequired
			}
		}
	}
	work := &deadLetterWork{
		origin:    origin,
		target:    origin.partition.Topic + s.deadLetter.suffix,
		reason:    reason,
		attempt:   max(1, origin.attempt),
		automatic: automatic,
		done:      make(chan struct{}),
	}
	// 死信和普通确认共享同一原始凭据。目标回执到达前不允许其它路径确认这条记录。
	origin.deadLetter = true
	s.deadLetterJob = work
	s.notify()
	go s.executeDeadLetter(work)
	return &DeadLetterReceipt{work: work}, nil
}

// dispatchDeadLetter 业务作用：保护必须发送死信的分区，由原派发权限申请真实死信。
// 参数说明：
// - ctx：当前派发等待及其实际分配的取消范围。
// - record：得到终态裁决后仍持有处理权的原记录。
// - reason：由当前派发路径核对的有限死信原因。
// 返回：死信和本地源确认均成功时返回 ErrConsumerDeadLettered，其余结果保持原失败位置。
func (s *consumerState) dispatchDeadLetter(ctx context.Context, record ConsumerRecord, reason DeadLetterReason) error {
	s.mu.Lock()
	if err := s.holdDispatch(record, true); err != nil {
		s.mu.Unlock()
		return err
	}
	for {
		receipt, err := s.admitDeadLetter(ctx, record, reason, true)
		if !errors.Is(err, ErrDeadLetterBusy) {
			s.mu.Unlock()
			if err != nil {
				return err
			}
			// 调用方可停止等待。原组仍保有物理投递及解除该分区保护的责任。
			outcome, err := receipt.Wait(ctx)
			if err != nil {
				return err
			}
			if !outcome.SourceAcknowledged {
				return ErrConsumerAssignment
			}
			return ErrConsumerDeadLettered
		}
		previous := s.deadLetterJob.done
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-previous:
		}
		s.mu.Lock()
	}
}

// Wait 业务作用：等待死信物理结果并保留其与源确认之间的区别。
// 参数说明：
// - ctx：本次等待范围。
// 返回：真实目标坐标和源是否仍有权确认；等待取消后仍可重复等待。
func (r *DeadLetterReceipt) Wait(ctx context.Context) (DeadLetterOutcome, error) {
	if r == nil || r.work == nil {
		return DeadLetterOutcome{}, ErrDeadLetterDisabled
	}
	if err := waitDone(ctx, r.work.done); err != nil {
		return DeadLetterOutcome{}, err
	}
	return r.work.result, r.work.err
}

// executeDeadLetter 业务作用：在原组独立维持目标投递，收到 Kafka 实际回执后才尝试确认输入。
// 参数说明：
// - work：本次冻结的原始证据、目标和结果槽。
// 返回：无返回值。写入真实结果，释放原死信任务并按所属分配处理原记录。
func (s *consumerState) executeDeadLetter(work *deadLetterWork) {
	ctx, cancel := context.WithTimeout(context.Background(), min(s.requestTimeout, 5*time.Minute))
	receipt, err := s.submitDeadLetter(ctx, work)
	cancel()
	var delivery Delivery
	if err == nil {
		// 原生接管后保留真实回执责任，业务等待的取消不能撤销已提交的死信。
		delivery, err = receipt.Wait(context.Background())
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	origin := work.origin
	origin.deadLetter = false
	current := s.assignment == origin.assignment && !s.closing && !s.source.admission.Load()
	if err == nil {
		work.result.Delivery = delivery
		if current {
			err = s.acknowledgeReceipt(origin)
			work.result.SourceAcknowledged = err == nil
		} else {
			err = ErrConsumerAssignment
		}
	}
	if !current {
		s.releaseEvidence(origin)
	}
	work.err = err
	s.deadLetterJob = nil
	close(work.done)
	s.notify()
}

// submitDeadLetter 业务作用：使用当前物理来源及目标证据，在实际发送前复验旧分配没有失权。
// 参数说明：
// - ctx：元数据、策略和发送准入的共同等待范围。
// - work：由当前组实际交付的原始记录及目标声明。
// 返回：实际生产客户端接管的回执；物理身份、策略或分配失效时拒绝。
func (s *consumerState) submitDeadLetter(ctx context.Context, work *deadLetterWork) (*Receipt, error) {
	source := Source{state: s.source}
	lease, err := source.acquireObservation(ctx, work.target, 0)
	if err != nil {
		return nil, err
	}
	defer lease.release()
	origin := work.origin
	identity, err := readTopicIdentity(ctx, lease.client, origin.partition.Topic)
	if err != nil {
		return nil, lease.checkOutcome(ctx, err)
	}
	if identity.topicID != origin.topicID {
		return nil, ErrReadIdentity
	}
	target, err := inspectDeadLetterTarget(ctx, lease.client, work.target)
	if err != nil {
		return nil, lease.checkOutcome(ctx, err)
	}
	if target.ClusterID != identity.cluster || target.TopicID == origin.topicID {
		return nil, ErrReadIdentity
	}
	lane := s.deadLetter.lane
	headers, size, err := prepareDeadLetter(origin.raw, origin.partition, s.source.name, identity.cluster,
		s.config.Group, string(work.reason), work.attempt, lane.config.MaxRecordBytes)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// 持有原 assignment 门禁至 Kafka 同步接管完成，旧分区不能在撤权后新发布证据。
	if s.assignment != origin.assignment || s.closing || s.source.admission.Load() {
		return nil, ErrConsumerAssignment
	}
	return lane.enqueuePrepared(ctx, size, func() *kgo.Record {
		return freezeRawKafkaRecord(work.target, -1, origin.raw, headers)
	}, nil)
}
