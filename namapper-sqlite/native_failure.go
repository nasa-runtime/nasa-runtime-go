package namappersqlite

type NativeFailureClass uint8

const (
	NativeFailureNone NativeFailureClass = iota
	NativeFailureStatement
	NativeFailureConstraint
	NativeFailureBusy
	NativeFailureAuthority
	NativeFailureInterrupted
	NativeFailureStorage
	NativeFailureCapacity
	NativeFailureBindings
	NativeFailureSchema
	NativeFailureProtocol
	NativeFailureOther
)

type NativeFailure struct {
	Code  uint32
	Class NativeFailureClass
}

// classifyNativeFailure 业务作用：只把本条原生数值证据归入固定SQLite主码类别，不通过错误正文或任意宿主链推断原因。
// 参数说明：
// - code：原StatementReport保留的首个实际失败码；零表示没有明确原生失败证据。
// 返回：独立数值与有限类别，不将一般ERROR冒称具体语法原因，不将INTERRUPT等同于用户取消，也不证明提交或回滚。
func classifyNativeFailure(code uint32) NativeFailure {
	failure := NativeFailure{
		Code:  code,
		Class: NativeFailureOther,
	}
	if code == 0 {
		failure.Class = NativeFailureNone
		return failure
	}
	// SQLite主码是稳定数值协议；这里只分类证据，不引入原生句柄、引擎调用或未支持平台的实现依赖。
	switch code & 0xff {
	case 1:
		failure.Class = NativeFailureStatement
	case 19:
		failure.Class = NativeFailureConstraint
	case 5, 6:
		failure.Class = NativeFailureBusy
	case 3, 8, 23:
		failure.Class = NativeFailureAuthority
	case 9:
		failure.Class = NativeFailureInterrupted
	case 10, 11, 13, 14, 26:
		failure.Class = NativeFailureStorage
	case 7, 18:
		failure.Class = NativeFailureCapacity
	case 20, 25:
		failure.Class = NativeFailureBindings
	case 17:
		failure.Class = NativeFailureSchema
	case 15:
		failure.Class = NativeFailureProtocol
	}
	return failure
}

// NativeFailure 业务作用：纯读取本次查询明确保留的原生失败事实，诊断无需遍历可能携带业务材料的宿主原因。
// 参数说明: 无。
// 返回：独立数值与固定类别；nil接收者或无明确码返回零，不证明查询成功或没有执行，不改写原Stage。
func (e *QueryError) NativeFailure() NativeFailure {
	if e == nil {
		return NativeFailure{}
	}
	return e.native
}

// NativeFailure 业务作用：纯读取命令本条原生失败证据，参数、影响量及外层事务失败不伪造SQLite原因。
// 参数说明: 无。
// 返回：独立数值与有限类别；nil或没有原生码返回零，不授予SQL或重试资格，不改变原错误链。
func (e *CommandError) NativeFailure() NativeFailure {
	if e == nil {
		return NativeFailure{}
	}
	return e.native
}

// String 业务作用：把原生证据类别转换为有限诊断标识，不动态展开SQL或宿主材料。
// 参数说明: 无。
// 返回：固定none/statement/constraint/busy/authority/interrupted/storage/capacity/bindings/schema/protocol/other，未知值为other。
func (c NativeFailureClass) String() string {
	switch c {
	case NativeFailureNone:
		return "none"
	case NativeFailureStatement:
		return "statement"
	case NativeFailureConstraint:
		return "constraint"
	case NativeFailureBusy:
		return "busy"
	case NativeFailureAuthority:
		return "authority"
	case NativeFailureInterrupted:
		return "interrupted"
	case NativeFailureStorage:
		return "storage"
	case NativeFailureCapacity:
		return "capacity"
	case NativeFailureBindings:
		return "bindings"
	case NativeFailureSchema:
		return "schema"
	case NativeFailureProtocol:
		return "protocol"
	default:
		return "other"
	}
}
