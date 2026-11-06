package nasecret

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
)

var readerFaults [6]nalog.EventGate

// observeSecretRead 业务作用：独立观察来源完整性和真实读取责任，不把解码失败或未知正文写入来源诊断。
// 参数说明：
// - calls：已进入的实际Read次数，包括异常退出的那次调用。
// - size：仅在完整成功时有意义的拼接正文长度，不代表失败时的实际已消费总量。
// - err：正常错误，不读取底层正文。
// - normal：是否正常返回，panic和Goexit采用固定异常类别。
// 返回：读取完成及恢复INFO、容量和期限WARN、非法与读取失败ERROR、取消INFO；同步日志不分离到后台。
func observeSecretRead(calls, size int, err error, normal bool) {
	if normal && err == nil {
		for index := range readerFaults {
			if decision := readerFaults[index].Recovery(); decision.Emit {
				secretLogger.Info("secret sources observed readable", "operation", "secret_read_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		secretLogger.Info("secret sources read", "operation", "secret_read_complete", "source_bytes", size, "read_calls", calls)
		return
	}
	index, reason, level := 2, "unreadable", slog.LevelError
	var failure *SecretError
	switch {
	case !normal:
		index, reason = 5, "reader_exited"
	case errors.Is(err, context.Canceled):
		index, reason, level = 3, "canceled", slog.LevelInfo
	case errors.Is(err, context.DeadlineExceeded):
		index, reason, level = 4, "deadline_exceeded", slog.LevelWarn
	case errors.As(err, &failure):
		switch failure.Kind() {
		case ReadLimit, InputTooLarge, TooManyFragments:
			index, reason, level = 1, "capacity", slog.LevelWarn
		case Unreadable:
		default:
			index, reason = 0, "invalid"
		}
	}
	if decision := readerFaults[index].Failure(); decision.Emit {
		secretLogger.Log(context.Background(), level, "secret sources rejected", "operation", "secret_read_reject", "reason", reason, "read_calls", calls, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
