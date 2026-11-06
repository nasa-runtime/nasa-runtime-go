package naml

import (
	"context"
	"errors"
	"log/slog"
)

// observe 业务作用：区分周期观察、基线切换和关闭等待的有限终态，不在控制锁内输出日志。
// 参数说明：
// - phase：0为周期复验、1为基线切换、2为真实关闭等待。
// - complete：该阶段是否完成，未完成且无错误表示异常退出。
// - err：正常返回的固定错误，不输出原始异常或文件路径。
// 返回：拒绝和恢复有限记录，基线成功切换为 INFO；周期成功不重复输出本层完成日志。
func (w *FileWatcher) observe(phase int, complete bool, err error) {
	operation := [...]string{"file_watcher_check", "file_watcher_reconcile", "file_watcher_wait"}[phase]
	if !complete {
		index, reason, level := len(configErrorKinds)+2, "abnormal_exit", slog.LevelError
		if err != nil {
			index, reason, level = classifyFailure(err)
		}
		if errors.Is(err, ErrFileWatcherStopped) {
			index, reason, level = len(configErrorKinds), "stopped", slog.LevelInfo
		}
		if decision := w.faults[phase][index].Failure(); decision.Emit {
			configLogger.Log(context.Background(), level, "configuration file watcher operation rejected", "operation", operation+"_reject", "owner_id", w.state.OwnerID, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range w.faults[phase] {
		if decision := w.faults[phase][index].Recovery(); decision.Emit {
			configLogger.Info("configuration file watcher operation observed complete", "operation", operation+"_recovered", "owner_id", w.state.OwnerID, "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	if phase == 1 {
		state := w.Snapshot()
		configLogger.Info("configuration file watcher baseline changed", "operation", operation+"_complete", "owner_id", state.OwnerID, "revision", state.Revision)
	}
}
