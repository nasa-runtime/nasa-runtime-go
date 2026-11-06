package nasecret

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
)

var secretLogger = nalog.For("nasecret")
var secretFaults [2][8]nalog.EventGate

// secretReason 业务作用：把材料失败映射为固定日志类别，任何原始错误、身份和字节都不进入日志。
// 参数说明：
// - err：调用结论，nil表示异常退出。
// 返回：固定类别及级别；容量、已销毁和期限WARN，取消INFO，非法材料或未知异常ERROR。
func secretReason(err error) (int, string, slog.Level) {
	if err == nil {
		return 7, "abnormal_exit", slog.LevelError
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
		case TooManyFragments, InputTooLarge, TooLarge, SnapshotLimit:
			return 1, "capacity", slog.LevelWarn
		case DecodeFailed:
			return 4, "decode_failed", slog.LevelError
		case Empty:
			return 5, "empty", slog.LevelError
		case Destroyed:
			return 6, "destroyed", slog.LevelWarn
		default:
			return 0, "invalid", slog.LevelError
		}
	}
	return 7, "abnormal_exit", slog.LevelError
}

// observeSecretPhase 业务作用：为解码和副本读取分别保留有限故障窗口，成功只解除同阶段的失败来源。
// 参数说明：
// - phase：0为解码，1为副本读取，不使用动态身份作为日志状态键。
// - err：正常失败原因，不读取其正文。
// - success：该阶段是否完整成功。
// 返回：在控制锁外同步记录失败或恢复，真实调用继续承担日志等待责任。
func observeSecretPhase(phase int, err error, success bool) {
	operation := [...]string{"secret_decode", "secret_copy"}[phase]
	if !success {
		index, reason, level := secretReason(err)
		if decision := secretFaults[phase][index].Failure(); decision.Emit {
			secretLogger.Log(context.Background(), level, "secret operation rejected", "operation", operation, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range secretFaults[phase] {
		if decision := secretFaults[phase][index].Recovery(); decision.Emit {
			secretLogger.Info("secret operation observed valid", "operation", operation+"_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}

// observeDecode 业务作用：在材料真正交付之前记录解码完成或拒绝，区分准备成功与业务资源已生效。
// 参数说明：
// - result：正常准备的材料，失败时为nil。
// - err：正常错误，不展开错误中的身份。
// - normal：是否正常返回，panic和Goexit保持原控制流。
// 返回：成功INFO只含长度；调用未交付前发生异常，原调用继续负责清除材料。
func observeDecode(result *SecretBytes, err error, normal bool) {
	if !normal || err != nil || result == nil {
		if !normal {
			err = nil
		}
		observeSecretPhase(0, err, false)
		return
	}
	observeSecretPhase(0, nil, true)
	secretLogger.Info("secret material decoded", "operation", "secret_decoded", "material_bytes", result.Snapshot().Bytes)
}

// observeSecretCopy 业务作用：记录读取拒绝及恢复，不为每次正常读取输出材料或重复事件。
// 参数说明：
// - err：正常读取错误。
// - normal：是否正常返回；异常不改变原控制流。
// 返回：有限结果日志；成功副本交付之前仍由原调用承担本次结果输出。
func observeSecretCopy(err error, normal bool) {
	if !normal {
		observeSecretPhase(1, nil, false)
		return
	}
	observeSecretPhase(1, err, err == nil)
}
