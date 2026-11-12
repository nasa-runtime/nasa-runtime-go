package napp

import (
	"context"
	"log/slog"
	"time"

	"nasa/nalog"
)

var notificationDispatcherInputFaults [6]nalog.EventGate

type notificationDispatcherEvent uint8

const (
	notificationDispatcherStart notificationDispatcherEvent = iota
	notificationDispatcherDispose
	notificationDispatcherStopping
	notificationDispatcherExpired
	notificationDispatcherComplete
)

// writeNotificationDispatcherEvents 业务作用：在独立受管日志任务中记录四个以内的固定阶段，避免输出阻塞关闭控制权威。
// 参数说明：
// - ctx：只保留宿主任务元数据的原上下文。
// - events：启动或清除、停止、期限与完成的有限事件，容量覆盖全生命周期最坏数量。
// - done：只有全部输出或异常展开真实结束后才关闭的完成凭据。
// 返回：无；日志异常请求控制面停止并标记失败，原始异常正文不进入日志，控制面仍真实排干其它子任务。
func (s *notificationDispatcherState) writeNotificationDispatcherEvents(ctx context.Context, events <-chan notificationDispatcherEvent, done chan<- struct{}) {
	returned := false
	defer func() {
		_ = recover()
		if !returned {
			s.logFailed.Store(true)
			s.requestNotificationStop()
			s.shortenNotificationDrain(time.Now())
		}
		close(done)
	}()
	for event := range events {
		operation, message := "notification_dispatcher_started", "Notification dispatcher started"
		switch event {
		case notificationDispatcherDispose:
			operation, message = "notification_dispatcher_dispose", "Unstarted notification dispatcher disposing"
		case notificationDispatcherStopping:
			operation, message = "notification_dispatcher_stopping", "Notification dispatcher admission stopped"
		case notificationDispatcherExpired:
			applicationLogger.WarnContext(ctx, "Notification dispatcher drain budget exhausted", "operation", "notification_dispatcher_drain_expired", "version", s.directory.state.version)
			continue
		case notificationDispatcherComplete:
			operation, message = "notification_dispatcher_completed", "Notification dispatcher actual tasks completed"
		}
		applicationLogger.InfoContext(ctx, message, "operation", operation, "version", s.directory.state.version, "rejection_suppressed", notificationDispatcherSuppressed(s.declines[:]), "wait_suppressed", notificationDispatcherSuppressed(s.waits[:]))
	}
	returned = true
}

// observeNotificationDispatcherWait 业务作用：区分单次等待期限与原执行域真实完成，观察不会提前归还业务或日志责任。
// 参数说明：
// - state：原执行域的固定等待门禁。
// - ctx：本次观察任务身份。
// - err：本次原观察错误，nil只在实际完成凭据成立时提供，不调用错误方法。
// 返回：取消INFO、期限WARN、未知上下文ERROR，各有固定独立窗口，实际完成后INFO恢复并报告抑制数，不持控制锁输出。
func observeNotificationDispatcherWait(state *notificationDispatcherState, ctx context.Context, err error) {
	if err == nil {
		for category := range state.waits {
			if event := state.waits[category].Recovery(); event.Emit {
				applicationLogger.InfoContext(ctx, "Notification dispatcher actual completion observed", "operation", "notification_dispatcher_wait_recovered", "version", state.directory.state.version, "category", category, "suppressed", event.Suppressed)
			}
		}
		return
	}
	category, level, reason := 2, slog.LevelError, "context"
	switch err {
	case context.Canceled:
		category, level, reason = 0, slog.LevelInfo, "canceled"
	case context.DeadlineExceeded:
		category, level, reason = 1, slog.LevelWarn, "deadline_exceeded"
	}
	if event := state.waits[category].Failure(); event.Emit {
		applicationLogger.Log(ctx, level, "Notification dispatcher wait ended without completion", "operation", "notification_dispatcher_wait", "version", state.directory.state.version, "reason", reason, "suppressed", event.Suppressed)
	}
}

// observeNotificationDispatcherRejection 业务作用：在拒绝入口资格后以固定来源观察非法、重复或尚未启动调用，不访问渠道或原始错误。
// 参数说明：
// - state：已捕获原执行域，nil使用固定进程输入来源。
// - ctx：原任务元数据，缺失时使用背景上下文。
// - err：固定入口错误或原context错误，只比较静态哨兵，不执行Error、Is或Unwrap。
// 返回：取消INFO、声明和期限WARN、未知上下文ERROR，每种原因独立限频并累计抑制数，不持执行控制锁输出。
func observeNotificationDispatcherRejection(state *notificationDispatcherState, ctx context.Context, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	category, level, reason := 5, slog.LevelError, "context"
	switch err {
	case ErrNotificationDispatcherInvalid:
		category, level, reason = 0, slog.LevelWarn, "invalid"
	case ErrNotificationDispatcherUsed:
		category, level, reason = 1, slog.LevelWarn, "claimed"
	case ErrNotificationDispatcherNotStarted:
		category, level, reason = 2, slog.LevelWarn, "not_started"
	case context.Canceled:
		category, level, reason = 3, slog.LevelInfo, "canceled"
	case context.DeadlineExceeded:
		category, level, reason = 4, slog.LevelWarn, "deadline_exceeded"
	}
	gate, version := &notificationDispatcherInputFaults[category], uint64(0)
	if state != nil {
		gate, version = &state.declines[category], state.directory.state.version
	}
	if event := gate.Failure(); event.Emit {
		applicationLogger.Log(ctx, level, "Notification dispatcher entry declined", "operation", "notification_dispatcher_rejected", "version", version, "reason", reason, "suppressed", event.Suppressed)
	}
}

// notificationDispatcherSuppressed 业务作用：为实际生命周期摘要交付固定门禁尚未报告的抑制总量，避免永久关闭后丢失拒绝诊断。
// 参数说明：
// - gates：原执行域固定原因集合，不按请求扩展。
// 返回：各有限窗口当前抑制数的饱和总和，不解除故障或伪造新的受理资格。
func notificationDispatcherSuppressed(gates []nalog.EventGate) uint64 {
	var total uint64
	for index := range gates {
		value := gates[index].Snapshot().Suppressed
		if value > ^uint64(0)-total {
			return ^uint64(0)
		}
		total += value
	}
	return total
}

// observeNotificationDispatcherFailure 业务作用：在真实任务及原日志任务结束后保留固定收尾失败诊断，不重新使用可能异常的宿主元数据。
// 参数说明: 无。
// 返回：最多一次背景上下文ERROR，输出异常只保留原固定失败，不递归格式化或传播panic正文；外层完成凭据仍等本次诊断实际退出。
func (s *notificationDispatcherState) observeNotificationDispatcherFailure() {
	defer func() {
		_ = recover()
	}()
	// 原元数据可能正是日志任务退出的原因，背景上下文避免再次访问同一宿主回调而遗失失败事实。
	applicationLogger.ErrorContext(context.Background(), "Notification dispatcher terminated without normal completion", "operation", "notification_dispatcher_failed", "version", s.directory.state.version)
}
