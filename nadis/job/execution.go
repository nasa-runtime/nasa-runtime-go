package job

import (
	"context"
	"log/slog"
)

type ExecutionDescription struct {
	Qualifier          string
	Namespace          string
	Shard              uint32
	RunID              string
	JobName            string
	WorkerName         string
	LogicalFireAt      int64
	TriggeredAt        int64
	Attempt            int32
	AttemptToken       int64
	DefinitionRevision int64
	ContractRevision   int64
	SchemaID           string
	WireCodec          WireCodec
	ProtocolVersion    int32
	PayloadSize        int
}

type Execution struct {
	state *executionState
}

type executionState struct {
	owner       *runAttemptState
	fanoutOwner *fanoutAttemptState
	fanout      *fanoutContextState
	description ExecutionDescription
	payload     *payloadState
	guard       *handlerExecutionGuard
	fanoutGuard *fanoutHandlerExecutionGuard
}

// Description 业务作用：显式交付原attempt已经核对的冻结业务身份与合同，使业务使用原token执行下游fencing。
// 参数说明: 无。
// 返回：完整值副本；空句柄拒绝，不从快照授予持续执行权，也不展开参数正文。
func (e *Execution) Description() (ExecutionDescription, error) {
	if e == nil || e.state == nil {
		return ExecutionDescription{}, ErrExecution
	}
	return e.state.description, nil
}

// Payload 业务作用：交付与冻结合同相同的不可变载荷句柄，字节副本及编码观察仍由原Payload接口控制。
// 参数说明: 无。
// 返回：冻结载荷；空执行上下文拒绝。不执行业务解码回调、不重新读取Redis或延长执行权，读取数据本身不是副作用授权。
func (e *Execution) Payload() (*Payload, error) {
	if e == nil || e.state == nil {
		return nil, ErrExecution
	}
	return &Payload{state: e.state.payload}, nil
}

// Checkpoint 业务作用：让冻结业务上下文继续使用原owner的单调门禁及受管调用取消边界，失权不能通过复制上下文绕过。
// 参数说明: 无。
// 返回：当前安全点可用时nil；空上下文、取消、过期或撤权固定拒绝。后续外部写入仍须使用原token及业务幂等。
func (e *Execution) Checkpoint() error {
	if e == nil || e.state == nil {
		return ErrExecution
	}
	if e.state.guard != nil {
		return e.state.guard.checkpoint()
	}
	if e.state.fanoutGuard != nil {
		return e.state.fanoutGuard.checkpoint()
	}
	if e.state.fanoutOwner != nil {
		return (&FanoutAttempt{state: e.state.fanoutOwner}).Checkpoint()
	}
	return (&RunAttempt{state: e.state.owner}).Checkpoint()
}

// CancellationRequested 业务作用：读取原attempt已经观察到的粘性取消事实及受管业务取消，不把未取消等同于仍持权。
// 参数说明: 无。
// 返回：已记录取消为真；空上下文拒绝，不轮询远端或启动取消监视器。
func (e *Execution) CancellationRequested() (bool, error) {
	if e == nil || e.state == nil {
		return false, ErrExecution
	}
	if g := e.state.guard; g != nil && g.ctx.Err() != nil {
		cause := context.Cause(g.ctx)
		if cause != errHandlerReturned && cause != ErrHandlerAuthority && cause != ErrRunAttemptTransferred {
			return true, nil
		}
	}
	if g := e.state.fanoutGuard; g != nil && g.cancellationRequested() {
		return true, nil
	}
	if s := e.state.fanoutOwner; s != nil {
		s.mu.Lock()
		cancelled := s.cancelled
		s.mu.Unlock()
		return cancelled, nil
	}
	s := e.state.owner
	s.mu.Lock()
	cancelled := s.cancelled
	s.mu.Unlock()
	return cancelled, nil
}

// String 业务作用：默认格式化不展开业务身份、token或参数材料。
// 参数说明: 无。
// 返回：固定上下文类别摘要。
func (e Execution) String() string {
	return "job.Execution"
}

// GoString 业务作用：详细格式化仍保持冻结执行材料私有。
// 参数说明: 无。
// 返回：固定类别摘要。
func (e Execution) GoString() string {
	return e.String()
}

// LogValue 业务作用：结构日志不自动读取执行合同或业务正文。
// 参数说明: 无。
// 返回：固定字符串属性，不触发业务解码或持久调用。
func (e Execution) LogValue() slog.Value {
	return slog.StringValue(e.String())
}
