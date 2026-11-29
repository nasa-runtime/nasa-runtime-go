package nafka

import (
	"context"
	"errors"
	"math"
	"slices"
	"strconv"
	"time"
)

var (
	ErrConsumerDeferred           = errors.New("Kafka consumer handler deferred processing")
	ErrConsumerRetryExhausted     = errors.New("Kafka consumer handler attempt limit reached")
	ErrConsumerDeadLettered       = errors.New("Kafka consumer record was confirmed on the dead-letter topic")
	ErrConsumerDeadLetterRequired = errors.New("Kafka consumer record requires a confirmed dead-letter delivery")
	ErrConsumerRequestDeadLetter  = errors.New("Kafka consumer handler requested a dead-letter delivery")
)

// consumerHandlerResult 业务作用：只将业务回调的有限状态交给重试裁决。
// 参数说明：
// - err：业务回调返回的结果，可以包装控制态延期。
// 返回：成功、显式死信、控制态延期或普通失败，不传播业务错误正文。
func consumerHandlerResult(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrConsumerRequestDeadLetter):
		return ErrConsumerRequestDeadLetter
	case errors.Is(err, ErrConsumerDeferred):
		return ErrConsumerDeferred
	default:
		return ErrConsumerHandler
	}
}

// ConsumerRetryConfig 控制类型化处理的普通失败预算。MaxAttempts 包含第一次尝试。
type ConsumerRetryConfig struct {
	MaxAttempts            uint32
	Backoff                time.Duration
	DeadLetterOnExhaustion bool
}

// freezeConsumerRetry 业务作用：在消费组建立前固定适用于类型化处理的失败预算。
// 参数说明：
// - config：启用重试时的最大次数和等待时间。
// - typed：当前组是否存在类型化处理入口。
// 返回：独立重试配置。空配置保留单次执行，非法期限或没有处理入口时拒绝。
func freezeConsumerRetry(config *ConsumerRetryConfig, typed bool) (ConsumerRetryConfig, error) {
	if config == nil {
		return ConsumerRetryConfig{}, nil
	}
	if !typed || config.Backoff < 0 {
		return ConsumerRetryConfig{}, ErrConfig
	}
	result := *config
	if result.MaxAttempts == 0 {
		result.MaxAttempts = 3
	}
	if result.Backoff == 0 {
		result.Backoff = 500 * time.Millisecond
	}
	return result, nil
}

// invokeConsumerRoute 业务作用：在同一个分区责任内处理普通失败及业务延期，退避期间保留该条记录的顺序。
// 参数说明：
// - ctx：同时观察调用取消和分配失权的处理范围。
// - assignment：当前 Kafka 分配自己的取消范围。
// - record：该组实际交付的原始记录。
// - declaration：按原有头部核实的线路声明。
// - route：冻结的解码、确认方式和业务回调入口。
// 返回：原记录、总投递与普通预算序号；失败、预算耗尽、取消和失权均不得生成确认。
func (s *consumerState) invokeConsumerRoute(ctx, assignment context.Context, record ConsumerRecord, declaration WireRoute, route ConsumerRoute) (ConsumerRecord, error) {
	deliveryAttempt, retryAttempt := uint32(1), uint32(1)
	for {
		// 退避之后需要重新证明旧分区仍可启动业务，不能让已经取消的等待开启下一次调用。
		if assignment.Err() != nil {
			return record, ErrConsumerAssignment
		}
		if err := s.beginDeliveryAttempt(ctx, record, deliveryAttempt); err != nil {
			return record, err
		}
		record.DeliveryAttempt = deliveryAttempt
		record.RetryAttempt = retryAttempt
		input := record
		if s.retry.MaxAttempts != 0 {
			input = copyDeliveryAttempt(record)
		} else if route.passthrough {
			// 回调可保留或修改自己的字节，原组仍需要原始证据交付和处置。
			input.CommittedRecord = cloneCommittedRecord(record.CommittedRecord)
		}
		err := s.invokeConsumerAttempt(ctx, input, declaration, route)
		if assignment.Err() != nil {
			return record, ErrConsumerAssignment
		}
		if waiting := ctx.Err(); waiting != nil {
			return record, waiting
		}
		if metricErr := s.recordConsumerHandlerOutcome(ctx, record, route, err); metricErr != nil {
			return record, metricErr
		}
		if s.retry.MaxAttempts == 0 {
			return record, err
		}
		switch {
		case errors.Is(err, ErrConsumerDeferred):
			// 控制态延期重新交付同一条记录，保留普通失败次数，以免短暂停机触发死信。
		case errors.Is(err, ErrConsumerHandler):
			if retryAttempt >= s.retry.MaxAttempts {
				return record, errors.Join(ErrConsumerRetryExhausted, err)
			}
			retryAttempt++
		default:
			return record, err
		}
		if deliveryAttempt < math.MaxUint32 {
			deliveryAttempt++
		}
		if err := s.markConsumerRetry(ctx, record, 1); err != nil {
			return record, err
		}

		// 保留该分区的顺序责任直到处理结束，其它分区可以继续派发。
		waitConsumerRetry(ctx, s.retry.Backoff)
	}
}

// waitConsumerRetry 业务作用：让取得顺序责任的派发等待重试退避或原执行范围撤销。
// 参数说明：
// - ctx：本次仍有权派发的取消范围。
// - delay：已经冻结的尝试间隔。
// 返回：无返回值。调用者醒来后重新复验权威及取消状态再开始业务处理。
func waitConsumerRetry(ctx context.Context, delay time.Duration) {
	timer := time.NewTimer(delay)
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
	timer.Stop()
}

// markConsumerRetry 业务作用：在同一组锁中登记真正安排的重试与分区仍由派发持有的事实。
// 参数说明：
// - ctx：本次仍能安排重试的取消范围。
// - record：本次真实回调需要继续重试的组凭据。
// - count：本次实际保留并安排重试的输入记录数。
// 返回：原分配继续掌握派发时登记并成功，否则不推进主题计数。
func (s *consumerState) markConsumerRetry(ctx context.Context, record ConsumerRecord, count int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.source.admission.Load() {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	receipt := s.currentReceipt(record)
	if receipt == nil || !receipt.dispatching {
		return ErrConsumerAssignment
	}
	// 原责任尚在，才允许把重试写进主题计数并保护等待中的处理顺序。
	if s.retryMetrics == nil {
		s.retryMetrics = make(map[string]uint64)
	}
	topic := receipt.partition.Topic
	previous := s.retryMetrics[topic]
	s.retryMetrics[topic] = previous + min(uint64(count), math.MaxUint64-previous)
	if !receipt.retrying {
		receipt.retrying = true
		s.notify()
	}
	return nil
}

// beginDeliveryAttempt 业务作用：在调用前将可信尝试次数写入仍有效的原凭据。
// 参数说明：
// - ctx：业务执行与退避共用的期限。
// - record：已经领取的实际交付凭据。
// - attempt：框架即将开始的投递序号。
// 返回：仅在原分配仍有效并持有处理责任时成功，否则保留原次数并拒绝调用。
func (s *consumerState) beginDeliveryAttempt(ctx context.Context, record ConsumerRecord, attempt uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.source.admission.Load() {
		return ErrClosed
	}
	receipt := s.currentReceipt(record)
	if receipt == nil || !receipt.dispatching {
		return ErrConsumerAssignment
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	receipt.attempt = attempt
	return nil
}

// copyDeliveryAttempt 业务作用：每次重试从同一原文得到独立业务入参，来源生产方不能指定真实次数。
// 参数说明：
// - original：本次派发尚未暴露给回调的原始记录及可信次数。
// 返回：可独立改动的业务输入，已替换任何 ASCII 大小写的来源次数头。
func copyDeliveryAttempt(original ConsumerRecord) ConsumerRecord {
	original.CommittedRecord = cloneCommittedRecord(original.CommittedRecord)
	original.Headers = slices.DeleteFunc(original.Headers, func(header Header) bool {
		return equalASCIIFold(header.Name, HeaderDeliveryAttempt)
	})
	original.Headers = append(original.Headers, Header{
		Name:  HeaderDeliveryAttempt,
		Value: strconv.AppendUint(nil, uint64(original.DeliveryAttempt), 10),
	})
	return original
}
