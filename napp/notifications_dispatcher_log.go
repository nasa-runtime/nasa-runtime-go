package napp

import (
	"context"
	"time"
)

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
		applicationLogger.InfoContext(ctx, message, "operation", operation, "version", s.directory.state.version)
	}
	returned = true
}

// observeNotificationDispatcherWait 业务作用：区分单次等待期限与原执行域真实完成，观察不会提前归还业务或日志责任。
// 参数说明：
// - state：原执行域的固定等待门禁。
// - ctx：本次观察任务身份。
// - expired：是否尚未取得实际完成事实就结束等待。
// 返回：期限观察有限WARN，之后真实完成INFO恢复，不持执行控制锁，也不输出原始错误。
func observeNotificationDispatcherWait(state *notificationDispatcherState, ctx context.Context, expired bool) {
	if expired {
		if event := state.waits.Failure(); event.Emit {
			applicationLogger.WarnContext(ctx, "Notification dispatcher completion wait expired", "operation", "notification_dispatcher_wait", "version", state.directory.state.version, "suppressed", event.Suppressed)
		}
	} else if event := state.waits.Recovery(); event.Emit {
		applicationLogger.InfoContext(ctx, "Notification dispatcher actual completion observed", "operation", "notification_dispatcher_wait_recovered", "version", state.directory.state.version, "suppressed", event.Suppressed)
	}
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
