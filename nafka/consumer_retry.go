package nafka

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"time"
)

var (
	ErrConsumerRetryExhausted     = errors.New("Kafka consumer handler attempt limit reached")
	ErrConsumerDeadLettered       = errors.New("Kafka consumer handler failure was confirmed on the dead-letter topic")
	ErrConsumerDeadLetterRequired = errors.New("Kafka consumer record requires a confirmed dead-letter delivery")
)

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

// invokeConsumerRoute 业务作用：在同一个分区责任内处理普通失败和退避，等待期间保留该条记录的顺序。
// 参数说明：
// - ctx：同时观察调用取消和分配失权的处理范围。
// - assignment：当前 Kafka 分配自己的取消范围。
// - record：该组实际交付的原始记录。
// - declaration：按原有头部核实的线路声明。
// - handle：冻结的解码和业务回调入口。
// 返回：原记录和真实投递次数；失败、预算耗尽和失权均不得生成确认。
func (s *consumerState) invokeConsumerRoute(ctx, assignment context.Context, record ConsumerRecord, declaration WireRoute, handle consumerRouteHandler) (ConsumerRecord, error) {
	for attempt := uint32(1); ; attempt++ {
		// 退避之后需要重新证明旧分区仍可启动业务，不能让已经取消的等待开启下一次调用。
		if assignment.Err() != nil {
			return record, ErrConsumerAssignment
		}
		if err := s.beginDeliveryAttempt(ctx, record, attempt); err != nil {
			return record, err
		}
		record.DeliveryAttempt = attempt
		input := record
		if s.retry.MaxAttempts != 0 {
			input = copyDeliveryAttempt(record)
		}
		err := callConsumerRoute(ctx, input, declaration, handle)
		if assignment.Err() != nil {
			return record, ErrConsumerAssignment
		}
		if waiting := ctx.Err(); waiting != nil {
			return record, waiting
		}
		if s.retry.MaxAttempts == 0 || !errors.Is(err, ErrConsumerHandler) {
			return record, err
		}
		if attempt >= s.retry.MaxAttempts {
			return record, errors.Join(ErrConsumerRetryExhausted, ErrConsumerHandler)
		}

		// 保留该分区的顺序责任直到处理结束，其它分区可以继续派发。
		timer := time.NewTimer(s.retry.Backoff)
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
		timer.Stop()
	}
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
