package nafka

import "errors"

var (
	ErrPassthroughSkip    = errors.New("Kafka passthrough handler safely skipped the record")
	ErrPassthroughInvalid = errors.New("Kafka passthrough handler rejected the original input")
	ErrPassthroughHalt    = errors.New("Kafka passthrough handler requires partition protection")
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
