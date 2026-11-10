package nainbox_core

// ProcessKind区分未确认零值与后端已确认提交的首次处理或重复处理。
type ProcessKind uint8

const (
	ProcessUnconfirmed ProcessKind = iota
	ProcessApplied
	ProcessDuplicate
)

// InboxProcess仅承载适配器声明的提交结果，不自行取得持久证据或执行transport ACK。
// 值的所有权由业务约定，默认格式化不展开业务返回值。
type InboxProcess[T any] struct {
	kind  ProcessKind
	value T
}

// NewAppliedProcess 业务作用：供持久适配器在外层COMMIT明确成功后交付首次处理的业务返回值。
// 参数说明：
// - value：已和Inbox标记同事务提交的业务结果。
// 返回：Applied声明；此构造器不验证数据库，也不能用于仅内层语句成功或提交未知的路径。
func NewAppliedProcess[T any](value T) InboxProcess[T] {
	return InboxProcess[T]{
		kind:  ProcessApplied,
		value: value,
	}
}

// NewDuplicateProcess 业务作用：供适配器在跳过业务且本轮外层事务明确提交后交付重复消费结果。
// 参数说明: 无。
// 返回：Duplicate声明，不携带首次业务值，不证明另一个业务原子域已经完成。
func NewDuplicateProcess[T any]() InboxProcess[T] {
	return InboxProcess[T]{
		kind: ProcessDuplicate,
	}
}

// Kind 业务作用：让输入消费者区分未确认、首次提交与重复吸收，避免按业务值零值猜测结果。
// 参数说明: 无。
// 返回：零值为ProcessUnconfirmed，合法构造结果为ProcessApplied或ProcessDuplicate。
func (p InboxProcess[T]) Kind() ProcessKind {
	return p.kind
}

// CanAcknowledge 业务作用：只为适配器明确交付的已提交结果开放输入确认分支。
// 参数说明: 无。
// 返回：Applied或Duplicate为true；调用者仍须同时要求处理函数error为nil，不能据部分结果吞掉事务失败。
func (p InboxProcess[T]) CanAcknowledge() bool {
	return p.kind == ProcessApplied || p.kind == ProcessDuplicate
}

// Value 业务作用：仅向授权业务取出首次提交的返回值，不把重复结果的零值误认为首次执行。
// 参数说明: 无。
// 返回：Applied交付原值与true；其它状态交付类型零值与false，不复制业务内部可变对象。
func (p InboxProcess[T]) Value() (T, bool) {
	if p.kind == ProcessApplied {
		return p.value, true
	}
	var zero T
	return zero, false
}

// String 业务作用：以有限提交摘要代替可能包含敏感业务数据的返回值。
// 参数说明: 无。
// 返回：固定Unconfirmed、Applied或Duplicate摘要，不调用业务值的方法。
func (p InboxProcess[T]) String() string {
	switch p.kind {
	case ProcessApplied:
		return "nainbox_core.InboxProcess(Applied)"
	case ProcessDuplicate:
		return "nainbox_core.InboxProcess(Duplicate)"
	default:
		return "nainbox_core.InboxProcess(Unconfirmed)"
	}
}

// GoString 业务作用：详细格式化同样不展开业务结果或执行其格式化回调。
// 参数说明: 无。
// 返回：与String一致的固定摘要。
func (p InboxProcess[T]) GoString() string {
	return p.String()
}
