package naml

import (
	"context"
	"log/slog"
)

// StopAdmission 业务作用：立即关闭基线切换准入并请求观察循环取消，不等待日志或提前释放真实读取责任。
// 参数说明: 无。
// 返回：重复调用安全；只请求停止，宿主仍须确认真实结束后才可关闭借入根。
func (w *FileWatcher) StopAdmission() {
	if w == nil || w.done == nil {
		return
	}
	w.mu.Lock()
	// 保护状态先于取消传播和终态日志成立，慢读取或输出不能延后撤销切换资格。
	w.state.StopRequested = true
	w.cancel()
	w.mu.Unlock()
}

// finish 业务作用：保留观察循环与已受理切换的真实结束责任，异常退出后不留下貌似可用的观察器。
// 参数说明：
// - normal：只有正常响应停止或父取消才为 true，panic/Goexit 均为异常退出。
// 返回：真实工作及终态日志完成后发布 Closed 并关闭 done，不关闭宿主根或自动恢复监听。
func (w *FileWatcher) finish(normal bool) {
	w.StopAdmission()
	w.mu.Lock()
	w.state.Failed = !normal
	if !normal {
		w.state.LastCheckOK = false
		w.state.Reason = "abnormal_exit"
	}
	pending := w.reconcileDone
	w.mu.Unlock()
	configLogger.Info("configuration file watcher admission closed", "operation", "file_watcher_stop", "owner_id", w.state.OwnerID, "state_sequence", 2)
	if !normal {
		// 观察能力已经丢失，先保留补读需求，宿主不得只凭旧成功状态继续依赖该观察器。
		_ = w.inbox.Notify(WatchBackendError)
		configLogger.Error("configuration file watcher exited unexpectedly", "operation", "file_watcher_exit", "owner_id", w.state.OwnerID, "reason", "abnormal_exit")
	}
	// 已受理切换可能仍在真实读取或同步日志中；停止请求不能代替其完成信号。
	if pending != nil {
		<-pending
	}
	configLogger.Info("configuration file watcher completed", "operation", "file_watcher_complete", "owner_id", w.state.OwnerID, "state_sequence", 3, "failed", !normal)
	w.mu.Lock()
	w.state.Closed = true
	w.mu.Unlock()
	close(w.done)
}

// Wait 业务作用：等待观察循环、已受理基线切换及其终态输出真实结束。
// 参数说明：
// - ctx：本次等待的取消或期限，不取消已受理切换，也不截断同步日志输出。
// 返回：正常结束为 nil，异常循环退出为 ErrFileWatcherExited；等待失败可再次调用，不释放借入根。
func (w *FileWatcher) Wait(ctx context.Context) error {
	if w == nil || w.done == nil || ctx == nil {
		return &ConfigError{kind: Invalid}
	}
	select {
	case <-w.done:
		return w.terminalError()
	default:
	}
	select {
	case <-w.done:
		return w.terminalError()
	case <-ctx.Done():
		select {
		case <-w.done:
			return w.terminalError()
		default:
		}
		w.observe(2, false, ctx.Err())
		return ctx.Err()
	}
}

// Shutdown 业务作用：请求停止并在宿主统一等待期限内观察真实排干。
// 参数说明：
// - ctx：本次等待的上下文，nil 拒绝且不发起停止。
// 返回：沿用 Wait 的完成或失败裁决，超时后观察器继续承担未退出责任。
func (w *FileWatcher) Shutdown(ctx context.Context) error {
	if ctx == nil {
		return &ConfigError{kind: Invalid}
	}
	w.StopAdmission()
	return w.Wait(ctx)
}

// terminalError 业务作用：在真实结束已确认后提供稳定退出裁决，不把异常失去观察能力视为正常关闭。
// 参数说明: 无。
// 返回：异常退出为固定错误，正常停止为 nil，不包含异常原文。
func (w *FileWatcher) terminalError() error {
	w.mu.Lock()
	failed := w.state.Failed
	w.mu.Unlock()
	w.observe(2, true, nil)
	if failed {
		return ErrFileWatcherExited
	}
	return nil
}

// Snapshot 业务作用：提供本地观察与真实在途责任，避免把取消请求或上一轮成功当成当前来源有效。
// 参数说明: 无。
// 返回：独立有限报告，父取消也体现 StopRequested；计数饱和，Closed 仅在完整排干后成立。
func (w *FileWatcher) Snapshot() FileWatcherReport {
	if w == nil || w.done == nil {
		return FileWatcherReport{}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	result := w.state
	result.StopRequested = result.StopRequested || w.ctx.Err() != nil
	return result
}

// Inbox 业务作用：让宿主消费合并观察信号，并按完整重扫票据确认需求。
// 参数说明: 无。
// 返回：固定实例，nil 或未初始化观察器为 nil；观察器停止不关闭 Wake，也不自动确认待处理信号。
func (w *FileWatcher) Inbox() *WatchInbox {
	if w == nil {
		return nil
	}
	return w.inbox
}

// String 业务作用：阻止默认格式化展开观察基线、根访问能力或内部任务状态。
// 参数说明: 无。
// 返回：固定类型标识。
func (w *FileWatcher) String() string {
	return "naml.FileWatcher{}"
}

// GoString 业务作用：使详细格式化保持观察材料脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (w *FileWatcher) GoString() string {
	return w.String()
}

// LogValue 业务作用：阻止结构化日志反射文件和配置材料。
// 参数说明: 无。
// 返回：固定类型标识。
func (w *FileWatcher) LogValue() slog.Value {
	return slog.StringValue(w.String())
}
