package nafka

import (
	"context"
	"errors"
)

var (
	ErrConsumerSkipped = errors.New("Kafka consumer record was skipped by configured policy")
	ErrConsumerHalted  = errors.New("Kafka consumer partition is held for explicit resolution")
)

// ConsumerRecordPolicy 决定无需进入业务回调的已分类记录如何处置。
type ConsumerRecordPolicy uint8

const (
	ConsumerRecordReport ConsumerRecordPolicy = iota
	ConsumerRecordSkip
	ConsumerRecordHalt
	ConsumerRecordDeadLetter
)

// ConsumerTombstonePolicy 只决定 Kafka null value 在匹配路由后的处置。
type ConsumerTombstonePolicy uint8

const (
	ConsumerTombstoneDeliver    ConsumerTombstonePolicy = 0
	ConsumerTombstoneSkip       ConsumerTombstonePolicy = ConsumerTombstonePolicy(ConsumerRecordSkip)
	ConsumerTombstoneHalt       ConsumerTombstonePolicy = ConsumerTombstonePolicy(ConsumerRecordHalt)
	ConsumerTombstoneDeadLetter ConsumerTombstonePolicy = ConsumerTombstonePolicy(ConsumerRecordDeadLetter)
)

// applyDispatchPolicy 业务作用：对已分类的当前记录执行显式跳过、等待处置或持久死信。
// 参数说明：
// - ctx：同时受调用与分配约束的等待范围。
// - assignment：当前分配的撤权信号。
// - record：由本组实际交付的原始凭据。
// - policy：冻结的业务处置方式。
// - reason：写入死信时采用的有限原因。
// - cause：原始分类，用于区分无匹配、无效输入等业务状态。
// 返回：保留原分类的处置结果。只有有效权限下的显式跳过或实际死信回执进入源确认。
func (g *ConsumerGroup) applyDispatchPolicy(ctx, assignment context.Context, record ConsumerRecord,
	policy ConsumerRecordPolicy, reason DeadLetterReason, cause error) error {
	switch policy {
	case ConsumerRecordSkip:
		err := g.acknowledge(ctx, record, true, nil)
		if err == nil {
			return errors.Join(cause, ErrConsumerSkipped)
		}
		if assignment.Err() != nil && errors.Is(err, context.Canceled) {
			err = ErrConsumerAssignment
		}
		return errors.Join(cause, err)
	case ConsumerRecordHalt:
		s := g.state
		s.mu.Lock()
		err := s.holdDispatch(record, false)
		s.mu.Unlock()
		if err != nil {
			return errors.Join(cause, err)
		}
		return errors.Join(cause, ErrConsumerHalted)
	case ConsumerRecordDeadLetter:
		return g.state.resolveDispatchDeadLetter(ctx, assignment, record, reason, cause)
	default:
		return cause
	}
}

// holdDispatch 业务作用：在持有组锁时按原凭据暂停同分区的后续业务。
// 参数说明：
// - record：当前分配且仍由派发持有的记录。
// - requiresDeadLetter：是否仅允许实际死信确认解除该条保护。
// 返回：成功时原记录保留至显式处置、真实死信回执或失权，否则拒绝。
func (s *consumerState) holdDispatch(record ConsumerRecord, requiresDeadLetter bool) error {
	if s.closing || s.source.admission.Load() {
		return ErrClosed
	}
	origin := s.currentReceipt(record)
	if origin == nil || !origin.dispatching {
		return ErrConsumerAssignment
	}
	if s.dispatchBlocked == nil {
		s.dispatchBlocked = make(map[ConsumerPartition]map[*processingReceipt]bool)
	}
	blocked := s.dispatchBlocked[origin.partition]
	if blocked == nil {
		blocked = make(map[*processingReceipt]bool)
		s.dispatchBlocked[origin.partition] = blocked
	}
	// 在结束当前派发前暂停分区。同分区同时有多份责任时，各自必须独立解除保护。
	blocked[origin] = blocked[origin] || requiresDeadLetter
	s.notify()
	return nil
}

// resolveDispatchDeadLetter 业务作用：将真实死信和原始分类一同提供给派发调用者。
// 参数说明：
// - ctx：当前派发范围。
// - assignment：Kafka 实际分配范围。
// - record：仍由当前派发持有的交付凭据。
// - reason：有限死信原因。
// - cause：触发死信的原业务分类。
// 返回：两类事实并存，已失权的派发不能借等待取消取得确认。
func (s *consumerState) resolveDispatchDeadLetter(ctx, assignment context.Context, record ConsumerRecord,
	reason DeadLetterReason, cause error) error {
	result := s.dispatchDeadLetter(ctx, record, reason)
	if assignment.Err() != nil && errors.Is(result, context.Canceled) {
		result = ErrConsumerAssignment
	}
	return errors.Join(cause, result)
}
