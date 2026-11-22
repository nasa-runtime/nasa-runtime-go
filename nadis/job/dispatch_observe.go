package job

import (
	"context"
	"log/slog"
)

var dispatchReasons = [...]string{
	"source_capacity",
	"execution_capacity",
	"input",
	"message",
	"unsettled",
	"storage",
	"confirmation",
	"wait",
}

// observeDispatch 业务作用：在既定保护状态后记录固定消费失败或拒绝，明确未读的临时监督等候不记失败。
// 参数说明：
// - err：组件固定错误，不读取任意错误正文。
// 返回：临时等候静默，其它拒绝限频WARN或ERROR且保留抑制数；输出不持控制锁，真实调用承担最终退出责任。
func (s *dispatchConsumerState) observeDispatch(err error) {
	if err == errDispatchSupervisionPaused {
		return
	}
	index, level := 6, slog.LevelWarn
	switch err {
	case ErrSourceBusy:
		index = 0
	case ErrHandlerCapacity, ErrDispatchBusy:
		index = 1
	case ErrHandlerNotFound, ErrHandlerAdmission, ErrDispatchConsumer:
		index = 2
	case ErrDispatchRecord:
		index, level = 3, slog.LevelError
	case ErrDispatchUnknown:
		index, level = 4, slog.LevelError
	case ErrDispatchStorage:
		index, level = 5, slog.LevelError
	case ErrLayoutContext:
		index = 7
	}
	if decision := s.events[index].Failure(); decision.Emit {
		s.logDispatch(level, "RedisJob dispatch operation refused or pending", dispatchReasons[index], decision.Suppressed, decision.Sequence)
	}
}

// recoverDispatch 业务作用：只在同类责任取得实际健康证据后记录恢复，旧未决消息不能因此重新获得准入。
// 参数说明：
// - index：固定事件下标，由组件内部提供。
// 返回：有故障历史时输出INFO和抑制数，否则静默，不修改准入或待核对集合。
func (s *dispatchConsumerState) recoverDispatch(index int) {
	if decision := s.events[index].Recovery(); decision.Emit {
		s.logDispatch(slog.LevelInfo, "RedisJob dispatch operation recovered", dispatchReasons[index], decision.Suppressed, decision.Sequence)
	}
}

// logDispatch 业务作用：输出不含来源凭据、Stream、消息、Run、任务及原始错误的固定消费事件。
// 参数说明：
// - level：固定事件级别。
// - message：组件固定文本。
// - reason：固定原因类别。
// - suppressed：同域省略数量。
// - sequence：同域事件序号。
// 返回：日志真实返回后结束，不关闭借用资源或提前归还业务容量。
func (s *dispatchConsumerState) logDispatch(level slog.Level, message, reason string, suppressed, sequence uint64) {
	layout := s.catalog.profile.layout
	jobLogger.Log(context.Background(), level, message,
		"source_id", layout.source.id,
		"layout_id", layout.id,
		"operation", "dispatch_consume",
		"reason", reason,
		"suppressed", suppressed,
		"event_sequence", sequence,
	)
}
