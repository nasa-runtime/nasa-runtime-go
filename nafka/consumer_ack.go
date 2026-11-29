package nafka

import (
	"context"
	"errors"
)

var (
	ErrConsumerAckMode    = errors.New("Kafka consumer record has no manual acknowledgement slot")
	ErrConsumerAckExpired = errors.New("Kafka consumer acknowledgement slot is no longer active")
	ErrConsumerAckMissing = errors.New("Kafka consumer handler did not acknowledge the current attempt")
)

// ConsumerAckMode 决定类型化处理成功后的本地确认条件。
type ConsumerAckMode uint8

const (
	ConsumerAckAuto ConsumerAckMode = iota
	ConsumerAckManual
)

type consumerAckSlot struct {
	receipt *processingReceipt
	ctx     context.Context
	closed  bool
	marked  bool
}

// WithAckMode 业务作用：为当前路由固定业务成功时的确认方式。
// 参数说明：
// - mode：使用成功自动确认，或要求在每次回调内明确确认。
// 返回：独立路由；模式非法或路由缺少回调时拒绝。
func (r ConsumerRoute) WithAckMode(mode ConsumerAckMode) (ConsumerRoute, error) {
	if r.handle == nil && r.batch == nil || mode > ConsumerAckManual {
		return ConsumerRoute{}, ErrConfig
	}
	r.ackMode = mode
	return r, nil
}

// Acknowledge 业务作用：将当前手动确认回调的意图临时写入本次尝试。
// 参数说明: 无。
// 返回：标记可在同一回调内幂等重复。回调失权或退出后拒绝；最终成功之前该标记不进入提交前缀。
func (r ConsumerRecord) Acknowledge() error {
	slot := r.ack
	if slot == nil {
		return ErrConsumerAckMode
	}
	receipt := slot.receipt
	owner := receipt.owner
	owner.mu.Lock()
	defer owner.mu.Unlock()
	// 核对尝试范围和原分配，旧回调持有的槽不能确认后续重试或重分配。
	if slot.closed || slot.ctx.Err() != nil || owner.closing || owner.source.admission.Load() ||
		owner.currentReceipt(r) != receipt || !receipt.dispatching {
		return ErrConsumerAckExpired
	}
	slot.marked = true
	return nil
}

// invokeConsumerAttempt 业务作用：为本次实际回调接续原文链路，并将手动确认限定在本次尝试内。
// 参数说明：
// - ctx：当前尝试和实际分配共同允许的执行范围。
// - input：用于本次解码和业务调用的原文副本。
// - declaration：已经核对的线路声明。
// - route：冻结的解码、确认方式和业务回调。
// 返回：自动模式保留原结果；手动模式缺失确认时计入普通失败，已有失败不会被临时确认覆盖。
func (s *consumerState) invokeConsumerAttempt(ctx context.Context, input ConsumerRecord, declaration WireRoute, route ConsumerRoute) (err error) {
	parent := s.observeConsumerTrace(input)
	ctx, span := s.startConsumerTrace(ctx, parent, KafkaTraceLinks{})
	if span != nil {
		defer span.Finish(0)
	}
	if route.ackMode == ConsumerAckAuto {
		return callConsumerRoute(ctx, input, declaration, route.handle)
	}
	slot := &consumerAckSlot{
		receipt: input.receipt,
		ctx:     ctx,
	}
	input.ack = slot
	defer func() {
		if confirmed := slot.seal(); err == nil && !confirmed {
			err = errors.Join(ErrConsumerHandler, ErrConsumerAckMissing)
		}
	}()
	return callConsumerRoute(ctx, input, declaration, route.handle)
}

// seal 业务作用：在业务回调退出后立即关闭本次临时确认权限并保留最终判断。
// 参数说明: 无。
// 返回：仍处于原分配且已确认时为真；外部迟到调用不会改变已经封存的结果。
func (s *consumerAckSlot) seal() bool {
	owner := s.receipt.owner
	owner.mu.Lock()
	defer owner.mu.Unlock()
	return s.sealLocked()
}

// sealLocked 业务作用：在原组锁内结束一个临时确认槽，整批可在同一时刻封存。
// 参数说明: 无。
// 返回：原回调在权限仍有效时标记该槽即为真，后续业务不可再确认。
func (s *consumerAckSlot) sealLocked() bool {
	receipt := s.receipt
	owner := receipt.owner
	// 先封存再读取结果，使并发确认无法跨越回调终点进入实际源位点。
	s.closed = true
	return s.marked && s.ctx.Err() == nil && owner.assignment == receipt.assignment &&
		!owner.closing && !owner.source.admission.Load() && receipt.dispatching
}
