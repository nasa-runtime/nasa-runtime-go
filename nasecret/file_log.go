package nasecret

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
)

var secretFileFaults [2][10]nalog.EventGate
var secretCloseFault nalog.EventGate

// secretFileReason 业务作用：将文件计划和加载失败映射到固定类别，避免位置、权限详情和底层错误泄漏。
// 参数说明：
// - err：正常脱敏错误，nil表示异常退出。
// 返回：固定索引、原因与级别；取消INFO，容量/变化/期限WARN，其余ERROR。
func secretFileReason(err error) (int, string, slog.Level) {
	if err == nil {
		return 9, "abnormal_exit", slog.LevelError
	}
	if errors.Is(err, context.Canceled) {
		return 2, "canceled", slog.LevelInfo
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return 3, "deadline_exceeded", slog.LevelWarn
	}
	var failure *SecretError
	if errors.As(err, &failure) {
		switch failure.Kind() {
		case TooManyFragments, InputTooLarge, TooLarge, ReadLimit, ReferenceLimit:
			return 1, "capacity", slog.LevelWarn
		case FileReadFailed, Unreadable:
			return 4, "unreadable", slog.LevelError
		case FileType:
			return 5, "file_type", slog.LevelError
		case SourceChanged:
			return 6, "source_changed", slog.LevelWarn
		case CloseFailed:
			return 7, "close_failed", slog.LevelError
		case DecodeFailed, Empty:
			return 8, "decode_failed", slog.LevelError
		default:
			return 0, "invalid", slog.LevelError
		}
	}
	return 9, "abnormal_exit", slog.LevelError
}

// observeSecretFile 业务作用：独立记录固定计划的准备和完整加载，保留每次真实关闭与输出责任。
// 参数说明：
// - phase：0为计划构造，1为材料加载。
// - err：正常错误，不读取原始正文。
// - normal：是否正常返回，异常退出保持原控制流。
// - files：构造时为声明数量，加载时为已读完且成功关闭的文件数量。
// - calls：加载中已进入的实际Read次数，构造为0。
// 返回：成功与恢复INFO，失败按固定类别限频，不输出根、路径、ID或摘要。
func observeSecretFile(phase int, err error, normal bool, files, calls int) {
	operation := [...]string{"secret_file_plan", "secret_file_load"}[phase]
	if !normal || err != nil {
		if !normal {
			err = nil
		}
		index, reason, level := secretFileReason(err)
		if decision := secretFileFaults[phase][index].Failure(); decision.Emit {
			secretLogger.Log(context.Background(), level, "secret file operation rejected", "operation", operation+"_reject", "reason", reason, "read_calls", calls, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range secretFileFaults[phase] {
		if decision := secretFileFaults[phase][index].Recovery(); decision.Emit {
			secretLogger.Info("secret file operation observed valid", "operation", operation+"_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	secretLogger.Info("secret file operation completed", "operation", operation+"_complete", "fragments", files, "read_calls", calls)
}

// observeSecretFileClose 业务作用：单独保留关闭失败证据，避免首要读取或取消原因遮蔽文件关闭失败。
// 参数说明：
// - failed：真实Close是否返回错误，不包含操作系统错误或路径。
// 返回：关闭失败固定ERROR，下一次真实关闭成功记录INFO恢复，所有输出仍在原加载调用内。
func observeSecretFileClose(failed bool) {
	if failed {
		if decision := secretCloseFault.Failure(); decision.Emit {
			secretLogger.Error("secret file close failed", "operation", "secret_file_close_reject", "reason", "close_failed", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := secretCloseFault.Recovery(); decision.Emit {
		secretLogger.Info("secret file close observed complete", "operation", "secret_file_close_recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
