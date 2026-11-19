package job

import (
	"context"
	"log/slog"
)

// logFanoutHandlerEvent 业务作用：以固定来源和执行域类别交付受管事件，业务身份及任意错误正文不进入日志。
// 参数说明：
// - level：已固定的事件级别。
// - message：内部固定类别文本。
// - reason：内部有限原因，不接受外部身份或响应文本。
// - suppressed：同域已抑制次数。
// - sequence：同域事件序号。
// 返回：无；调用方已发布保护，不在状态锁内输出，并保留真实控制责任到输出结束。
func (s *fanoutHandlerExecutorState) logFanoutHandlerEvent(level slog.Level, message, reason string, suppressed, sequence uint64) {
	jobLogger.Log(context.Background(), level, message,
		"source_id", s.catalog.profile.layout.source.id,
		"layout_id", s.catalog.profile.layout.id,
		"operation", "fanout_handler",
		"reason", reason,
		"suppressed", suppressed,
		"event_sequence", sequence,
	)
}

// observeFanoutHandlerFailure 业务作用：按有限原因限频报告容量、控制及业务结局，不能在诊断中猜测或清除持久责任。
// 参数说明：
// - err：组件固定结局，不执行任意错误对象的格式化方法。
// 返回：有限INFO、WARN或ERROR；调用方在可能失权或未收口时先保护，再允许日志阻塞。
func (s *fanoutHandlerExecutorState) observeFanoutHandlerFailure(err error) {
	index, reason, level := 10, "control", slog.LevelError
	switch err {
	case ErrFanoutHandlerCapacity:
		index, reason, level = 0, "capacity", slog.LevelWarn
	case ErrFanoutHandlerDuplicate:
		index, reason, level = 1, "duplicate", slog.LevelWarn
	case ErrFanoutHandlerAdmission, ErrFanoutStartClosed, ErrFanoutFinishClosed:
		index, reason, level = 2, "admission", slog.LevelWarn
	case ErrFanoutHandlerAuthority:
		index, reason, level = 3, "authority", slog.LevelWarn
	case ErrFanoutHandlerUnsettled:
		index, reason = 4, "unsettled"
	case ErrFanoutHandlerTimeout:
		index, reason, level = 5, "timeout", slog.LevelWarn
	case ErrFanoutHandlerInvocation:
		index, reason = 6, "invocation"
	case ErrLayoutContext:
		index, reason, level = 7, "wait_timeout", slog.LevelWarn
	case context.Canceled:
		index, reason, level = 8, "cancelled", slog.LevelInfo
	case ErrFanoutHandlerRenewal:
		index, reason = 11, "renewal"
	}
	s.emitFanoutHandlerFailure(index, reason, level)
}

// emitFanoutHandlerFailure 业务作用：原子限频固定域并在锁外交付，重复拒绝不扩张状态或打印动态材料。
// 参数说明：
// - index：已经限定在固定事件数组内的内部序号。
// - reason：与该序号固定对应的原因。
// - level：固定事件级别。
// 返回：首次或限频允许时输出；抑制只影响观察，不改变任何执行权、容量或Pending。
func (s *fanoutHandlerExecutorState) emitFanoutHandlerFailure(index int, reason string, level slog.Level) {
	if decision := s.events[index].Failure(); decision.Emit {
		s.logFanoutHandlerEvent(level, "RedisJob fanout handler event", reason, decision.Suppressed, decision.Sequence)
	}
}

// observeFanoutHandlerAbnormalExit 业务作用：在异常栈已保护且实际控制即将退出时交付固定异常类别。
// 参数说明: 无。
// 返回：有限ERROR，不读取panic正文，不推断一次持久操作是否已经写入。
func (s *fanoutHandlerExecutorState) observeFanoutHandlerAbnormalExit() {
	s.emitFanoutHandlerFailure(9, "abnormal_exit", slog.LevelError)
}

// recoverFanoutHandlerAdmission 业务作用：完整取得本地容量和物理责任后交付先前容量及重复拒绝的抑制摘要。
// 参数说明: 无。
// 返回：有限INFO；不改变共同停止位，不把另一物理片成功当作清除旧Pending。
func (s *fanoutHandlerExecutorState) recoverFanoutHandlerAdmission() {
	s.recoverFanoutHandlerEvent(0)
	s.recoverFanoutHandlerEvent(1)
}

// recoverFanoutHandlerEvent 业务作用：在真实成功或等待结束后报告有限恢复，永久关闭域不因观察而重新开放。
// 参数说明：
// - index：仅允许容量、重复、业务异常、等待和控制域的内部固定序号。
// 返回：有抑制摘要时INFO；其它原因不报告恢复，不清除未决或修改准入。
func (s *fanoutHandlerExecutorState) recoverFanoutHandlerEvent(index int) {
	if index != 0 && index != 1 && index != 6 && index != 7 && index != 10 {
		return
	}
	if decision := s.events[index].Recovery(); decision.Emit {
		s.logFanoutHandlerEvent(slog.LevelInfo, "RedisJob fanout handler responsibility recovered", "recovered", decision.Suppressed, decision.Sequence)
	}
}
