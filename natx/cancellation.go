package natx

import (
	"context"
	"errors"
	"fmt"
	"reflect"
)

var cancellationWrapperTypes = [3]reflect.Type{
	reflect.TypeOf(errors.Join(context.Canceled)),
	reflect.TypeOf(fmt.Errorf("%w", context.Canceled)),
	reflect.TypeOf(fmt.Errorf("%w/%w", context.Canceled, context.DeadlineExceeded)),
}

// CancellationCause 业务作用：从标准包装及本包名义错误读取明确取消事实，让诊断不执行任意业务错误方法。
// 参数说明：
// - cause：调用期间须稳定的错误，最多核对64个节点；未知类型不调用Error、Is、As或Unwrap。
// 返回：只可能为context.Canceled、context.DeadlineExceeded或nil；未确认提交、清理失败、panic或预算不足均为nil，不替代物理事务证据。
func CancellationCause(cause error) error {
	var pending [64]error
	pending[0] = cause
	count, visited := 1, 0
	canceled, deadline := false, false
	for count > 0 {
		if visited == len(pending) {
			return nil
		}
		count--
		current := pending[count]
		pending[count] = nil
		visited++
		if current == context.Canceled {
			canceled = true
			continue
		}
		if current == context.DeadlineExceeded {
			deadline = true
			continue
		}
		children, hard := cancellationChildren(current)
		if hard || len(children) > len(pending)-visited-count {
			// 物理结果未知或清理失败不能因另一个取消分支降成普通取消；容量失证同样不猜测完整原因。
			return nil
		}
		for _, child := range children {
			pending[count] = child
			count++
		}
	}
	if canceled {
		return context.Canceled
	}
	if deadline {
		return context.DeadlineExceeded
	}
	return nil
}

// cancellationChildren 业务作用：只在已知框架和标准库名义类型上读取原因，未知业务类型不能获得诊断回调权。
// 参数说明：
// - cause：当前固定错误节点，不通过接口方法识别未知包装。
// 返回：已知包装的有限子项和严重物理失败标记；未知、nil或typed nil为无子项，不执行宿主方法。
func cancellationChildren(cause error) ([]error, bool) {
	if cause == ErrDriverCleanup || cause == ErrSessionCleanup || cause == ErrConnectionQueryClose || cause == ErrConnectionClosePanic || cause == ErrConnectionCloseExit || cause == ErrSessionClosePanic || cause == ErrSessionCloseExit || cause == ErrSessionCancelPanic || cause == ErrSessionCancelExit {
		// 已明确的物理清理或取消回调失败优先保持严重类别，不能由并列的普通context取消降低级别。
		return nil, true
	}
	switch failure := cause.(type) {
	case connectionFailure:
		return []error{failure.cause}, false
	case *connectionFailure:
		if failure != nil {
			return []error{failure.cause}, false
		}
	case sessionFailure:
		return []error{failure.cause}, failure.cleanup != nil
	case *sessionFailure:
		if failure != nil {
			return []error{failure.cause}, failure.cleanup != nil
		}
	case RunError:
		return []error{failure.Cause}, failure.RollbackError != nil || failure.CommitOutcome == CommitUnknown || failure.Kind == RollbackFailure
	case *RunError:
		if failure != nil {
			return []error{failure.Cause}, failure.RollbackError != nil || failure.CommitOutcome == CommitUnknown || failure.Kind == RollbackFailure
		}
	case PanicError, *PanicError, driverCleanupFailure, *driverCleanupFailure:
		return nil, true
	default:
		actual := reflect.TypeOf(cause)
		if cause == nil || reflect.ValueOf(cause).Kind() == reflect.Pointer && reflect.ValueOf(cause).IsNil() {
			return nil, false
		}
		for _, expected := range cancellationWrapperTypes {
			if actual != expected {
				continue
			}
			// 精确类型来自标准库实际构造入口，只有其固定解包实现可以运行；相同方法签名不构成许可。
			if joined, ok := cause.(interface{ Unwrap() []error }); ok {
				return joined.Unwrap(), false
			}
			if wrapped, ok := cause.(interface{ Unwrap() error }); ok {
				return []error{wrapped.Unwrap()}, false
			}
		}
	}
	return nil, false
}
