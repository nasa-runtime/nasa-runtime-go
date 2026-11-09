package natx

import "errors"

// CommitOutcome 表示是否获得物理提交证据；未尝试提交与提交结果未知不能互换。
type CommitOutcome string

const (
	CommitNotAttempted CommitOutcome = "NotAttempted"
	CommitConfirmed    CommitOutcome = "Committed"
	CommitRejected     CommitOutcome = "Rejected"
	CommitUnknown      CommitOutcome = "Unknown"
)

// FailureKind 区分事务建立、业务裁决、物理回滚和提交的不确定性。
type FailureKind string

const (
	InfrastructureFailure FailureKind = "Infrastructure"
	BusinessRollback      FailureKind = "BusinessRollback"
	RollbackOnly          FailureKind = "RollbackOnly"
	RollbackFailure       FailureKind = "RollbackFailed"
	CommitFailure         FailureKind = "CommitUnknown"
	CommitRejectedFailure FailureKind = "CommitRejected"
)

// RunError 保留业务首因和物理回滚错误，不通过错误文本猜测数据库是否提交。
// Kind 为 BusinessRollback 或 RollbackOnly 才表示本次 Rollback 得到成功确认。
// Cause 和 RollbackError 可能包含驱动敏感数据，默认格式化只显示稳定分类。
type RunError struct {
	Kind          FailureKind
	CommitOutcome CommitOutcome
	Cause         error
	RollbackError error
}

// Error 的业务作用：提供不含 SQL、连接串和业务正文的事务失败分类。
// 参数说明: 无。
// 返回: 稳定分类，不格式化底层驱动或业务错误。
func (e RunError) Error() string {
	return "natx: " + string(e.Kind)
}

// Unwrap 的业务作用：允许分别识别业务原因、rollback-only 和回滚故障。
// 参数说明: 无。
// 返回: 非空原因的新切片；底层错误可能包含敏感信息。
func (e RunError) Unwrap() []error {
	var causes []error
	if e.Cause != nil {
		causes = append(causes, e.Cause)
	}
	if e.RollbackError != nil {
		causes = append(causes, e.RollbackError)
	}
	return causes
}

// GoString 的业务作用：避免详细格式化展开业务原因或驱动错误。
// 参数说明: 无。
// 返回: 只含稳定分类的描述。
func (e RunError) GoString() string {
	return e.Error()
}

// PanicError 在业务 panic 后的物理回滚失败时，同时保留原 panic 值与回滚证据。
type PanicError struct {
	Value   any
	Failure *RunError
}

// Error 的业务作用：报告异常退出后的回滚失败，不泄露原 panic 正文。
// 参数说明: 无。
// 返回: 稳定的异常退出分类。
func (e PanicError) Error() string {
	return "natx: panic followed by rollback failure"
}

// Unwrap 的业务作用：使恢复入口读取回滚失败并识别原错误。
// 参数说明: 无。
// 返回: 回滚失败与原 panic 中的 error；其它类型的原值通过 Value 读取。
func (e PanicError) Unwrap() []error {
	causes := []error{e.Failure}
	if original, ok := e.Value.(error); ok {
		causes = append(causes, original)
	}
	return causes
}

// GoString 的业务作用：避免详细格式化展开原 panic 或驱动错误。
// 参数说明: 无。
// 返回: 不含业务正文的异常退出分类。
func (e PanicError) GoString() string {
	return e.Error()
}

var (
	ErrRollbackOnly = errors.New("natx: transaction marked rollback-only")
	ErrNoTx         = errors.New("natx: active transaction required")
	ErrNoPool       = errors.New("natx: database pool is not installed")
	ErrInvalidCall  = errors.New("natx: context and callback are required")
	ErrTxClosed     = errors.New("natx: transaction scope is closed")
	ErrInterrupted  = errors.New("natx: transaction callback did not return normally")
	ErrUnjoinedWork = errors.New("natx: transaction callback left nested work running")
)
