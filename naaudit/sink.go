package naaudit

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"

	"nasa/nalog"
	outbox "nasa/naoutbox-core"
)

var ErrInterrupted = errors.New("naaudit: audit call interrupted")

type OutboxAuditSinkConfig struct {
	Writer        outbox.OutboxWriter
	MaxOperations int
}

// OutboxAuditSink同步借用固定writer，值副本共享真实操作额度，不取得底层关闭权或持久化保证。
type OutboxAuditSink struct {
	state *auditSinkState
}

type auditSinkState struct {
	writer outbox.OutboxWriter
	limit  int64
	active atomic.Int64
	faults [3]nalog.EventGate
}

// NewOutboxAuditSink 业务作用：冻结原同步写入端及有限接纳额度，让审计映射沿用宿主明确的写入合同。
// 参数说明：
// - ctx：准备和日志的原预算，不能为取消后的准备续期。
// - config：借入的非空OutboxWriter及1至1024个真实并发操作。
// 返回：显式同步记录端；空能力、非法额度或取消拒绝，不启动后台任务、建立数据库事务或关闭借入writer。
func NewOutboxAuditSink(ctx context.Context, config OutboxAuditSinkConfig) (*OutboxAuditSink, error) {
	if ctx == nil {
		observeAuditPreparation(ctx, 0)
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		observeAuditPreparation(ctx, 1)
		return nil, NewAuditWriteError(err)
	}
	if nilAuditWriter(config.Writer) || config.MaxOperations < 1 || config.MaxOperations > 1024 {
		observeAuditPreparation(ctx, 0)
		return nil, ErrInvalid
	}
	sink := &OutboxAuditSink{state: &auditSinkState{
		writer: config.Writer,
		limit:  int64(config.MaxOperations),
	}}
	observeAuditPreparation(ctx, -1)
	auditLogger.InfoContext(ctx, "audit writer prepared", "operation", "writer_prepared", "max_operations", config.MaxOperations)
	if err := ctx.Err(); err != nil {
		observeAuditPreparation(ctx, 1)
		return nil, NewAuditWriteError(err)
	}
	return sink, nil
}

// nilAuditWriter 业务作用：调用写入端之前拒绝接口中的类型化空能力，不执行宿主格式化或方法。
// 参数说明：
// - writer：本次准备借入的同步写入端。
// 返回：空接口或可空动态值为nil时true。
func nilAuditWriter(writer outbox.OutboxWriter) bool {
	if writer == nil {
		return true
	}
	v := reflect.ValueOf(writer)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

// Record 业务作用：在原预算内生成一次审计Outbox身份并同步追加一次，保留写入端及其实际收尾责任。
// 参数说明：
// - ctx：传给映射后写入的原context，保留任务标识、取消及截止。
// - event：已核实并脱敏的冻结审计事实，调用期间不得改写其句柄。
// 返回：nil仅表示writer明确接纳，即使随后取消也保留该事实；错误和异常不重试，不推断数据库提交、回滚或下游投递。
func (s *OutboxAuditSink) Record(ctx context.Context, event *AuditEvent) (err error) {
	if s == nil || s.state == nil {
		return NewAuditWriteError(ErrInvalid)
	}
	state := s.state
	accepted, category := false, 0
	err = NewAuditWriteError(ErrInterrupted)
	defer func() {
		if accepted {
			defer state.active.Add(-1)
		}
		state.observeRecord(ctx, err, category)
	}()
	if ctx == nil || event == nil || event.state == nil {
		return NewAuditWriteError(ErrInvalid)
	}
	frozen := *event
	if cause := ctx.Err(); cause != nil {
		category = 2
		return NewAuditWriteError(cause)
	}
	// 随机身份生成、原writer及defer和最终日志尚未实际退出时，副本不能取得替代额度。
	if !state.acquire() {
		category = 1
		return NewAuditWriteError(ErrCapacity)
	}
	accepted = true
	mapped, cause := frozen.IntoOutboxEvent()
	if cause != nil {
		return NewAuditWriteError(cause)
	}
	if cause := ctx.Err(); cause != nil {
		// 身份生成可能消耗原预算，尚未开始追加时取消必须阻止新的外部副作用。
		category = 2
		return NewAuditWriteError(cause)
	}
	if cause := state.writer.Append(ctx, mapped); cause != nil {
		return NewAuditWriteError(cause)
	}
	// 原writer的nil是其声明的接纳事实，迟到取消不能把已经接纳的事件伪装成未执行。
	return nil
}

// acquire 业务作用：原子预留固定真实调用额度，避免重叠写入与映射在内部排队扩大保留量。
// 参数说明: 无。
// 返回：预留成功为true；满额立即false，所有值副本共享同一计数。
func (s *auditSinkState) acquire() bool {
	for {
		active := s.active.Load()
		if active >= s.limit {
			return false
		}
		if s.active.CompareAndSwap(active, active+1) {
			return true
		}
	}
}

// InFlight 业务作用：观察本记录端尚未实际结束的映射、写入、defer及最终日志责任。
// 参数说明: 无。
// 返回：真实操作数；空或零值为0，不证明writer内的投递或业务事务已经排干。
func (s *OutboxAuditSink) InFlight() int64 {
	if s == nil || s.state == nil {
		return 0
	}
	return s.state.active.Load()
}

// String 业务作用：防止普通诊断展开宿主写入端或其材料。
// 参数说明: 无。
// 返回：固定记录端类型摘要。
func (s OutboxAuditSink) String() string {
	return "naaudit.OutboxAuditSink"
}

// GoString 业务作用：详细格式化同样保持借入writer和私有运行状态不可见。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s OutboxAuditSink) GoString() string {
	return s.String()
}

var _ AuditSink = (*OutboxAuditSink)(nil)
