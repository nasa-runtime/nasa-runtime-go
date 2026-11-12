package nanotify_core

import "time"

type NotifyErrorKind uint8

const (
	NotifyOther NotifyErrorKind = iota
	NotifyTimeout
	NotifyUnavailable
	NotifyRateLimited
	NotifyRejected
	NotifyAuthentication
	NotifyInvalidRequest
)

type RetrySafety uint8

const (
	RetryNever RetrySafety = iota
	RetrySafe
)

type NotifyError struct {
	kind       NotifyErrorKind
	retry      RetrySafety
	retryAfter *time.Duration
}

// NewNotifyError 业务作用：把渠道失败限定为稳定分类并默认禁止重发，不保留原始响应、URL或错误链。
// 参数说明：
// - kind：七个固定渠道错误之一，未知值保守归Other。
// 返回：不具安全重发证据的错误；超时本身不证明下游没有受理。
func NewNotifyError(kind NotifyErrorKind) *NotifyError {
	if kind > NotifyInvalidRequest {
		kind = NotifyOther
	}
	return &NotifyError{kind: kind}
}

// NewRetryableNotifyError 业务作用：显式记录未发送或服务明确拒绝后的安全重发证据，不自动执行重试。
// 参数说明：
// - kind：稳定渠道分类，未知值保守归Other。
// - retryAfter：服务要求的可选最小等待，nil与显式零不同，负时长拒绝。
// 返回：独立重试声明，后续宿主仍须满足总预算、次数与退避；没有安全证据时必须使用默认禁止重发的构造入口。
func NewRetryableNotifyError(kind NotifyErrorKind, retryAfter *time.Duration) (*NotifyError, error) {
	if retryAfter != nil && *retryAfter < 0 {
		return nil, ErrInvalid
	}
	err := NewNotifyError(kind)
	err.retry = RetrySafe
	if retryAfter != nil {
		duration := *retryAfter
		err.retryAfter = &duration
	}
	return err, nil
}

// Kind 业务作用：交付错误的固定渠道分类，不访问外部错误或响应正文。
// 参数说明: 无。
// 返回：七种稳定分类之一，错误不含任意原始cause。
func (e NotifyError) Kind() NotifyErrorKind {
	return e.kind
}

// Retry 业务作用：让宿主区分默认禁止重发和业务显式确认安全的失败，不凭超时推断未发送。
// 参数说明: 无。
// 返回：固定安全声明和独立最小等待副本，修改返回指针不改写原证据。
func (e NotifyError) Retry() (RetrySafety, *time.Duration) {
	if e.retryAfter == nil {
		return e.retry, nil
	}
	duration := *e.retryAfter
	return e.retry, &duration
}

// Error 业务作用：格式化渠道失败时只展示稳定分类，避免连接材料与响应正文进入错误链。
// 参数说明: 无。
// 返回：固定分类名称，不包含重试时长或业务输入。
func (e NotifyError) Error() string {
	return e.kind.String()
}

// GoString 业务作用：详细格式化渠道错误也保持失败材料私有。
// 参数说明: 无。
// 返回：与普通错误格式一致的固定分类。
func (e NotifyError) GoString() string {
	return e.Error()
}

// String 业务作用：交付渠道中立的稳定失败标签，未知领域值不能扩展指标维度。
// 参数说明: 无。
// 返回：七个固定snake_case分类，未知值为other。
func (k NotifyErrorKind) String() string {
	switch k {
	case NotifyTimeout:
		return "timeout"
	case NotifyUnavailable:
		return "unavailable"
	case NotifyRateLimited:
		return "rate_limited"
	case NotifyRejected:
		return "rejected"
	case NotifyAuthentication:
		return "authentication"
	case NotifyInvalidRequest:
		return "invalid_request"
	default:
		return "other"
	}
}
