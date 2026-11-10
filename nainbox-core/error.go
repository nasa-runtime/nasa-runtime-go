package nainbox_core

// InboxTransactionError表达持久适配器提供的事务阶段，不能用普通有限投递预算丢弃提交未知的责任。
type InboxTransactionError uint8

const (
	RollbackOnly InboxTransactionError = iota + 1
	CommitRejected
	CommitUncertain
	RollbackFailed
	Infrastructure
)

// Valid 业务作用：区分适配器明确提供的事务阶段与Go开放整数枚举的非法值。
// 参数说明: 无。
// 返回：仅五个已声明阶段为true。
func (e InboxTransactionError) Valid() bool {
	return e >= RollbackOnly && e <= Infrastructure
}

// RequiresUnboundedRedelivery 业务作用：禁止将提交裁决失败或回滚未确认的原消息按普通有限预算送入死信。
// 参数说明: 无。
// 返回：CommitRejected、CommitUncertain、RollbackFailed及非法值为true；其余仅表示本类别未要求无限重投。
func (e InboxTransactionError) RequiresUnboundedRedelivery() bool {
	switch e {
	case RollbackOnly, Infrastructure:
		return false
	default:
		// 非法阶段没有明确未提交证据，保守保留输入责任，不能把未知整数当作可放弃的业务拒绝。
		return true
	}
}

// Error 业务作用：向transport交付不含SQL、消息或业务材料的有限事务阶段摘要。
// 参数说明: 无。
// 返回：五类稳定文本；零值或越界值为未确认摘要。
func (e InboxTransactionError) Error() string {
	switch e {
	case RollbackOnly:
		return "nainbox: transaction rollback-only"
	case CommitRejected:
		return "nainbox: transaction commit rejected"
	case CommitUncertain:
		return "nainbox: transaction commit uncertain"
	case RollbackFailed:
		return "nainbox: transaction rollback failed"
	case Infrastructure:
		return "nainbox: transaction infrastructure failed"
	default:
		return "nainbox: transaction unconfirmed"
	}
}

// GoString 业务作用：详细格式化保持相同有限事务阶段摘要。
// 参数说明: 无。
// 返回：与Error一致的安全文本。
func (e InboxTransactionError) GoString() string {
	return e.Error()
}

// InboxStoreError默认摘要隐藏驱动和业务材料，授权调用者可显式读取原证据。
type InboxStoreError struct {
	cause error
}

// NewInboxStoreError 业务作用：保留原持久化或业务拒绝证据，同时阻止默认诊断输出任意错误正文。
// 参数说明：
// - cause：原错误，可包含具体事务阶段；本构造器不调用其任何方法。
// 返回：固定ErrStore分类与可解包证据，不根据错误文本判断重复或提交结果。
func NewInboxStoreError(cause error) *InboxStoreError {
	return &InboxStoreError{cause: cause}
}

// Error 业务作用：保护SQL、连接、消息身份和业务正文不进入普通错误摘要。
// 参数说明: 无。
// 返回：固定持久化未确认文本，空接收者同样安全。
func (e *InboxStoreError) Error() string {
	return ErrStore.Error()
}

// String 业务作用：值形式的普通诊断也隐藏私有cause，不调用其错误或格式化方法。
// 参数说明: 无。
// 返回：固定ErrStore摘要。
func (e InboxStoreError) String() string {
	return ErrStore.Error()
}

// Unwrap 业务作用：允许授权业务显式核对原失败和事务阶段，不替调用方输出材料。
// 参数说明: 无。
// 返回：原cause，空接收者返回nil。
func (e *InboxStoreError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// Is 业务作用：提供固定持久化失败类别，不遍历或格式化任意原错误。
// 参数说明：
// - target：调用者需要识别的错误类别。
// 返回：ErrStore为true，其余原证据由标准错误链继续检查。
func (e *InboxStoreError) Is(target error) bool {
	return target == ErrStore
}

// GoString 业务作用：详细格式化同样保持原失败证据私有。
// 参数说明: 无。
// 返回：固定ErrStore摘要。
func (e InboxStoreError) GoString() string {
	return ErrStore.Error()
}
