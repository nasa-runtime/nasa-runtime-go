package job

import "log/slog"

var handlerEventReasons = [...]string{
	"capacity",
	"duplicate",
	"admission",
	"input",
	"unsettled",
	"authority",
	"timeout",
	"invocation",
	"wait",
	"cancelled",
}

// observeHandlerRejection 业务作用：把本地拒绝映射到固定有限事件域，任意业务名称不建立日志状态。
// 参数说明：
// - err：内部固定错误，不读取错误正文。
// 返回：必要时输出限频事件；不改变准入或执行责任。
func (s *handlerExecutorState) observeHandlerRejection(err error) {
	kind := 3
	switch err {
	case ErrHandlerCapacity:
		kind = 0
	case ErrHandlerDuplicate:
		kind = 1
	case ErrHandlerAdmission:
		kind = 2
	case ErrHandlerAuthority:
		kind = 5
	}
	s.observeHandlerFailure(kind)
}

// observeHandlerFailure 业务作用：在保护已发布后记录固定拒绝或执行失败，保留抑制数量且不展开业务材料。
// 参数说明：
// - kind：封闭事件下标，由组件内部提供。
// 返回：首次及限频窗口允许时输出WARN或ERROR；日志不持状态锁，调用方保留真实退出责任。
func (s *handlerExecutorState) observeHandlerFailure(kind int) {
	if decision := s.events[kind].Failure(); decision.Emit {
		level := slog.LevelWarn
		if kind == 4 || kind == 7 {
			level = slog.LevelError
		} else if kind == 9 {
			level = slog.LevelInfo
		}
		s.logHandlerEvent(level, "RedisJob handler execution refused or stopped", handlerEventReasons[kind], decision.Suppressed, decision.Sequence)
	}
}

// recoverHandlerEvent 业务作用：仅在同类责任真正恢复后交付有界恢复事件，旧owner不会因恢复日志重新持权。
// 参数说明：
// - kind：本次实际恢复的固定事件下标。
// 返回：有历史失败时输出INFO及抑制数，否则不输出。
func (s *handlerExecutorState) recoverHandlerEvent(kind int) {
	if decision := s.events[kind].Recovery(); decision.Emit {
		s.logHandlerEvent(slog.LevelInfo, "RedisJob handler execution recovered", handlerEventReasons[kind], decision.Suppressed, decision.Sequence)
	}
}

// recoverHandlerAdmission 业务作用：在完整容量与唯一责任已经取得后记录准入恢复，不根据任意候选推断健康。
// 参数说明: 无。
// 返回：仅恢复容量、重复及输入事件；持久未决和撤权事件不能由新调用消除。
func (s *handlerExecutorState) recoverHandlerAdmission() {
	for _, kind := range []int{0, 1, 3} {
		s.recoverHandlerEvent(kind)
	}
}

// logHandlerEvent 业务作用：输出不含业务身份、token、载荷、摘要及异常正文的执行域事件。
// 参数说明：
// - level：固定事件级别。
// - message：组件固定文本。
// - reason：固定原因类别。
// - suppressed：同域省略事件数量。
// - sequence：同域单调事件序号。
// 返回：日志实际返回后结束；不关闭来源或改变业务状态。
func (s *handlerExecutorState) logHandlerEvent(level slog.Level, message, reason string, suppressed, sequence uint64) {
	layout := s.catalog.profile.layout
	jobLogger.Log(nil, level, message,
		"source_id", layout.source.id,
		"layout_id", layout.id,
		"operation", "handler_execute",
		"reason", reason,
		"suppressed", suppressed,
		"event_sequence", sequence,
	)
}
