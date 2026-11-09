package naoutbox_core

import (
	"context"
	"reflect"
)

type PublishErrorClass uint8

const (
	NoPublishFailure PublishErrorClass = iota
	Terminal
	Transient
)

// OutboxPublishError默认摘要不展开下游材料，原证据只经Unwrap提供给授权业务。
type OutboxPublishError struct {
	class    PublishErrorClass
	cause    error
	canceled bool
}

// NewTerminalPublishError 业务作用：由发布端明确声明确定性协议、身份或路由拒绝。
// 参数说明：
// - cause：可选原拒绝证据，不直接进入日志或默认摘要。
// 返回：Terminal类别；本声明不能证明其它历史attempt没有未知结果，也不自动移除或标死事件。
func NewTerminalPublishError(cause error) *OutboxPublishError {
	return &OutboxPublishError{
		class: Terminal,
		cause: cause,
	}
}

// NewTransientPublishError 业务作用：保留网络失败、取消、期限和远端结果未知的待投责任。
// 参数说明：
// - cause：可选原失败证据。
// 返回：Transient类别，不得消耗确定性死信预算。
func NewTransientPublishError(cause error) *OutboxPublishError {
	return &OutboxPublishError{
		class: Transient,
		cause: cause,
	}
}

// Error 业务作用：提供不包含地址、凭据、事件或错误正文的固定失败摘要。
// 参数说明: 无。
// 返回：有效Terminal为确定性拒绝摘要，其余均为未确认摘要。
func (e *OutboxPublishError) Error() string {
	if e != nil && e.class == Terminal {
		return "naoutbox: publish terminal rejection"
	}
	return "naoutbox: publish unconfirmed"
}

// Unwrap 业务作用：保留原下游证据供宿主显式检查，不替调用方输出材料。
// 参数说明: 无。
// 返回：原cause；空错误返回nil。
func (e *OutboxPublishError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// GoString 业务作用：保证详细格式化也不展开下游错误。
// 参数说明: 无。
// 返回：与默认摘要相同的固定文本。
func (e OutboxPublishError) GoString() string {
	return e.Error()
}

// PublishClass 业务作用：只信任发布端直接交付的封闭错误类别，不解析错误正文或调用任意错误方法。
// 参数说明：
// - err：发布端的一次结果。
// 返回：nil为NoPublishFailure，直接有效Terminal为Terminal，其它错误保守为Transient；包裹后的类别须由发布端重新明确声明。
func PublishClass(err error) PublishErrorClass {
	if err == nil {
		return NoPublishFailure
	}
	if failure, ok := err.(*OutboxPublishError); ok && failure != nil && failure.class == Terminal {
		return Terminal
	}
	return Transient
}

type OutboxPublisher interface {
	// Publish 业务作用：发布单个稳定事件并交付下游接纳证据。
	// 参数说明：
	// - ctx：原轮次期限，不因本事件重新计时。
	// - event：可独立持有的事件副本，租户来自受信写入归因。
	// 返回：只有明确Committed或Duplicate等业务确认才能nil；网络与未知结果返回Transient，调用必须等待全部派生工作退出。
	Publish(ctx context.Context, event OutboxEvent) error
}

type PublisherFunc func(context.Context, OutboxEvent) error

// Publish 业务作用：将宿主同步发布闭包接入单事件确认合同。
// 参数说明：
// - ctx：原轮次期限。
// - event：本次独立事件副本。
// 返回：原闭包结果；空闭包拒绝，不能作为发布成功。
func (f PublisherFunc) Publish(ctx context.Context, event OutboxEvent) error {
	if f == nil {
		return NewTransientPublishError(ErrInvalid)
	}
	return f(ctx, event)
}

type DispatchReport struct {
	Published  int
	Total      int
	FirstError error
	valid      bool
}

// IsComplete 业务作用：辨认本轮已确认的完整成功前缀，防止零报告被误认为成功。
// 参数说明: 无。
// 返回：本轮有效、无失败且成功数等于批次总数时true；不证明下游没有重复效果。
func (r DispatchReport) IsComplete() bool {
	return r.valid && r.FirstError == nil && r.Published == r.Total
}

// nilPublisher 业务作用：在移交事件前拒绝空发布端，包括类型化nil。
// 参数说明：
// - publisher：借入的同步发布端。
// 返回：空接口或可空动态值为nil时true。
func nilPublisher(publisher OutboxPublisher) bool {
	if publisher == nil {
		return true
	}
	value := reflect.ValueOf(publisher)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

// DispatchInOrder 业务作用：对宿主持有的有限批次逐条同步发布，在首错处交付可确认的成功前缀。
// 参数说明：
// - ctx：整批原期限，不重置每条事件的预算。
// - events：最多1024条、逻辑合计最多256MiB的已归因事件，调用期间不得并发修改。
// - publisher：只在下游接纳确认后返回nil的同步发布端。
// 返回：完整成功或首个失败报告；整批字段先检查，输入不被删除或恢复，panic/Goexit由持有者保留全部批次责任。
func DispatchInOrder(ctx context.Context, events []OutboxEvent, publisher OutboxPublisher) (report DispatchReport) {
	result := error(ErrInterrupted)
	defer func() {
		observeOperation(&directFaults, result, "direct_dispatch")
	}()
	if ctx == nil || nilPublisher(publisher) || len(events) > 1024 {
		result = ErrInvalid
		return DispatchReport{FirstError: result}
	}
	var total int64
	for _, event := range events {
		size, err := eventSize(event, MaxPayloadBytes)
		if err != nil || size > 256<<20-total {
			result = ErrInvalid
			return DispatchReport{FirstError: result}
		}
		total += size
	}
	if err := ctx.Err(); err != nil {
		result = &OutboxPublishError{
			class:    Transient,
			cause:    err,
			canceled: true,
		}
		return DispatchReport{FirstError: result}
	}
	report = dispatchEvents(ctx, events, publisher)
	result = report.FirstError
	return report
}

// dispatchEvents 业务作用：串行等待每条真实发布，仅确认成功前缀，首个失败或取消后停止后缀。
// 参数说明：
// - ctx：原轮次预算。
// - events：已验证并由调用方保留的有限有序批次。
// - publisher：非空、按真实接纳结果返回的发布端。
// 返回：逐条nil确认的前缀及首错；不重试、不删除、不解释错误正文。
func dispatchEvents(ctx context.Context, events []OutboxEvent, publisher OutboxPublisher) DispatchReport {
	report := DispatchReport{
		Total: len(events),
		valid: true,
	}
	for _, event := range events {
		if err := ctx.Err(); err != nil {
			report.FirstError = &OutboxPublishError{
				class:    Transient,
				cause:    err,
				canceled: true,
			}
			break
		}
		if err := publisher.Publish(ctx, cloneEvent(event)); err != nil {
			if failure, ok := err.(*OutboxPublishError); ok && failure != nil && (failure.class == Terminal || failure.class == Transient) {
				// 已调用发布端的失败保留远端未知责任，不沿用其它阶段的发送前取消标记。
				report.FirstError = &OutboxPublishError{
					class: failure.class,
					cause: err,
				}
			} else {
				report.FirstError = NewTransientPublishError(err)
			}
			break
		}
		// 发布端实际返回nil是确认点；期限稍后结束不能抹掉已经确认的前缀。
		report.Published++
	}
	return report
}
