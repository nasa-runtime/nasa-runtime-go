package naoutbox_core

import (
	"context"
	"errors"
	"reflect"
	"strings"

	"nasa/nalog"
)

var (
	ErrArchiveUnconfirmed     = errors.New("naoutbox: archive unconfirmed")
	ErrArchiveReceiptMismatch = errors.New("naoutbox: archive receipt identity mismatch")
	archiveFaults             [4]nalog.EventGate
)

// ArchiveReceipt由归档端确认稳定事件已幂等落地；身份匹配仍不替代SQL清理角色与终态复验。
type ArchiveReceipt struct {
	EventID string
}

// OutboxArchive由宿主提供持久幂等归档，调用必须同步等待全部派生工作和defer退出。
type OutboxArchive interface {
	// Archive 业务作用：按稳定事件身份幂等保存完整归档事件，不因重投创建第二份业务记录。
	// 参数说明：
	// - ctx：原轮次剩余预算，不按单次写入重新计时。
	// - event：已验证的独立事件副本，归因及正文保持原持久事实。
	// 返回：只有持久落地确认才交付匹配收据；失败或结果未知返回错误，调用方保留源事件。
	Archive(ctx context.Context, event OutboxEvent) (ArchiveReceipt, error)
	// ReceiptOf 业务作用：重查原事件是否已经归档，供回包丢失后的恢复先确认事实再决定是否写入。
	// 参数说明：
	// - ctx：原轮次剩余预算。
	// - eventID：原稳定事件身份，不从正文重新推导。
	// 返回：存在时交付收据与true，明确未归档为false；不可达或结果未知返回错误，不能伪装成未命中。
	ReceiptOf(ctx context.Context, eventID string) (ArchiveReceipt, bool, error)
}

// OutboxArchiveError保持默认摘要安全，原下游原因只经Unwrap供授权宿主显式检查。
type OutboxArchiveError struct {
	cause error
}

// NewOutboxArchiveError 业务作用：保存归档失败或结果未知的原证据，不把原始正文带入默认诊断。
// 参数说明：
// - cause：可选原归档或传输证据。
// 返回：统一未确认分类，不声明归档不存在、不自动重试或授权删除。
func NewOutboxArchiveError(cause error) *OutboxArchiveError {
	return &OutboxArchiveError{cause: cause}
}

// Error 业务作用：默认错误输出不展开归档地址、凭据、事件或原始错误。
// 参数说明: 无。
// 返回：固定未确认摘要。
func (e *OutboxArchiveError) Error() string {
	return ErrArchiveUnconfirmed.Error()
}

// Unwrap 业务作用：保留宿主显式检查的原归档、取消或收据拒绝原因。
// 参数说明: 无。
// 返回：原cause，空错误为nil。
func (e *OutboxArchiveError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// Is 业务作用：让宿主识别固定归档未确认分类，不解析错误文本。
// 参数说明：
// - target：待比较的错误分类。
// 返回：ErrArchiveUnconfirmed为true，其它原因沿原错误链匹配。
func (e *OutboxArchiveError) Is(target error) bool {
	return target == ErrArchiveUnconfirmed
}

// GoString 业务作用：详细格式化同样不展开原归档材料。
// 参数说明: 无。
// 返回：固定安全摘要。
func (e OutboxArchiveError) GoString() string {
	return ErrArchiveUnconfirmed.Error()
}

// ConfirmArchiveReceipt 业务作用：先重查归档事实，只在明确未归档时执行一次幂等写入，拒绝错误收据和不确定结果。
// 参数说明：
// - ctx：原调用或清理轮次剩余预算，包含实际回调、defer与诊断责任。
// - event：1MiB正文界限内的完整受信事件，调用结束前不得并发修改。
// - archive：宿主借入的同步持久归档端，调用并行及完整生命周期由宿主限制。
// 返回：原预算内确认的匹配收据；失败交付零收据和安全错误，源事件仍须保留，不执行SQL或自动重试。
func ConfirmArchiveReceipt(ctx context.Context, event OutboxEvent, archive OutboxArchive) (receipt ArchiveReceipt, err error) {
	err = NewOutboxArchiveError(ErrInterrupted)
	category := 2
	defer func() {
		observeArchiveConfirmation(err, category)
	}()
	if ctx == nil || nilArchive(archive) || ValidateEvent(event, MaxPayloadBytes) != nil {
		category = 0
		return ArchiveReceipt{}, NewOutboxArchiveError(ErrInvalid)
	}
	if cause := ctx.Err(); cause != nil {
		category = 1
		return ArchiveReceipt{}, NewOutboxArchiveError(cause)
	}
	frozen := cloneEvent(event)
	// 重查不可达不等于未归档，必须先取得明确未命中，才能避免回包未知后的盲目重写。
	receipt, exists, cause := archive.ReceiptOf(ctx, frozen.EventID)
	if cause != nil {
		return ArchiveReceipt{}, NewOutboxArchiveError(cause)
	}
	if cause := ctx.Err(); cause != nil {
		return ArchiveReceipt{}, NewOutboxArchiveError(cause)
	}
	if !exists {
		receipt, cause = archive.Archive(ctx, frozen)
		if cause != nil {
			return ArchiveReceipt{}, NewOutboxArchiveError(cause)
		}
		// 超时只结束接流资格，不结束原归档函数；真实退出后仍不能把迟到结果交付为本轮清理依据。
		if cause := ctx.Err(); cause != nil {
			return ArchiveReceipt{}, NewOutboxArchiveError(cause)
		}
	}
	// 收据必须绑定原稳定身份；空值、大小写变化或其它事件的收据都不能解除源行保留责任。
	if receipt.EventID != frozen.EventID {
		category = 3
		return ArchiveReceipt{}, NewOutboxArchiveError(ErrArchiveReceiptMismatch)
	}
	receipt.EventID = strings.Clone(frozen.EventID)
	return receipt, nil
}

// nilArchive 业务作用：在移交任何事件材料前拒绝空接口及类型化nil归档端。
// 参数说明：
// - archive：宿主借入的归档端。
// 返回：空值为true，不调用宿主方法。
func nilArchive(archive OutboxArchive) bool {
	if archive == nil {
		return true
	}
	value := reflect.ValueOf(archive)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

// String 业务作用：默认收据诊断不输出事件身份。
// 参数说明: 无。
// 返回：固定收据类型摘要。
func (r ArchiveReceipt) String() string {
	return "naoutbox_core.ArchiveReceipt"
}

// GoString 业务作用：详细格式化同样保持收据身份私有。
// 参数说明: 无。
// 返回：固定安全摘要。
func (r ArchiveReceipt) GoString() string {
	return r.String()
}

// observeArchiveConfirmation 业务作用：以固定四类来源记录归档确认、失败与恢复，不按事件或归档端扩张状态。
// 参数说明：
// - cause：原裁决，不输出原始错误或业务材料。
// - category：固定非法、调用前取消、调用后未确认、身份不匹配分类。
// 返回：确认INFO，拒绝ERROR或调用前取消WARN，恢复INFO；实际日志返回前调用仍未结束。
func observeArchiveConfirmation(cause error, category int) {
	if cause == nil {
		for i := range archiveFaults {
			if event := archiveFaults[i].Recovery(); event.Emit {
				outboxLogger.Info("outbox archive confirmation recovered", "operation", "archive_confirmation_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		outboxLogger.Info("outbox archive receipt confirmed", "operation", "archive_receipt_confirmed")
		return
	}
	if event := archiveFaults[category].Failure(); event.Emit {
		if category == 1 {
			outboxLogger.Warn("outbox archive confirmation canceled before call", "operation", "archive_confirmation_reject", "category", category, "suppressed", event.Suppressed)
		} else {
			outboxLogger.Error("outbox archive receipt unconfirmed", "operation", "archive_confirmation_reject", "category", category, "suppressed", event.Suppressed)
		}
	}
}
