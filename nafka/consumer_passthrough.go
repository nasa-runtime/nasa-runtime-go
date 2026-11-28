package nafka

import (
	"context"
	"errors"
)

var (
	ErrPassthroughSkip    = errors.New("Kafka passthrough handler safely skipped the record")
	ErrPassthroughInvalid = errors.New("Kafka passthrough handler rejected the original input")
	ErrPassthroughHalt    = errors.New("Kafka passthrough handler requires partition protection")
	ErrPassthroughFatal   = errors.New("Kafka passthrough handler terminated the consumer group")
)

// passthroughConsumerResult 业务作用：把原文回调结果收敛为原组可核验的有限处置。
// 参数说明：
// - err：业务回调的结果，可能附带仅供业务内部使用的诊断。
// 返回：有效的单一处置或普通业务失败。处置冲突时保护分区，外部不暴露业务诊断正文。
func passthroughConsumerResult(err error) error {
	if err == nil {
		return nil
	}
	var result error
	for _, action := range []error{
		ErrPassthroughSkip,
		ErrPassthroughInvalid,
		ErrPassthroughHalt,
		ErrPassthroughFatal,
		ErrConsumerRequestDeadLetter,
		ErrConsumerDeferred,
	} {
		if errors.Is(err, action) {
			if result != nil {
				// 冲突中可能包含确认和保护两种要求，无法判定安全时不能推进源位点。
				return ErrPassthroughHalt
			}
			result = action
		}
	}
	if result == nil {
		return ErrConsumerHandler
	}
	return result
}

// stopPassthroughGroup 业务作用：允许仍拥有原文派发权的回调令当前组进入失败终态。
// 参数说明：
// - ctx：原回调与分配共用的取消范围。
// - assignment：当前分配的撤权信号。
// - record：组交给本次回调的原始记录。
// 返回：原组已经停止准入时返回 ErrPassthroughFatal，撤权或取消时保留相应原因。
func (s *consumerState) stopPassthroughGroup(ctx, assignment context.Context, record ConsumerRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.source.admission.Load() {
		return ErrClosed
	}
	receipt := s.currentReceipt(record)
	// 撤销的回调不能终止重新分配后的组，原凭据和分配必须在关闭准入时仍然有效。
	if assignment.Err() != nil || receipt == nil || !receipt.dispatching {
		return ErrConsumerAssignment
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// 先撤销这个组的交付和未接管的提交资格；实际离组仍由持有连接的组负责。
	s.stopLocked(ErrPassthroughFatal)
	return ErrPassthroughFatal
}
