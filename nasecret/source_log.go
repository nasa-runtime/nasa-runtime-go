package nasecret

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
)

var secretSourceFaults [8]nalog.EventGate

// observeSecretSources 业务作用：观察整批混合来源的真实完成、拒绝与恢复，避免单个文件结束被误当成完整材料可用。
// 参数说明：
// - sources：本次来源声明数量，不展开类型内部数据。
// - files：已经读取、复核并真实关闭的文件数。
// - calls：全部来源已经承担的实际Read调用数。
// - err：正常失败，正常nil才表示完整解码成功。
// - normal：主流程是否正常返回，false保持原panic或Goexit语义。
// 返回：取消INFO、容量与期限WARN、其它失败ERROR；成功INFO且清除固定来源故障，不输出ID、路径、材料或原始错误。
func observeSecretSources(sources, files, calls int, err error, normal bool) {
	if !normal || err != nil {
		index, reason, level := 7, "abnormal_exit", slog.LevelError
		var failure *SecretError
		switch {
		case !normal:
		case errors.Is(err, context.Canceled):
			index, reason, level = 0, "canceled", slog.LevelInfo
		case errors.Is(err, context.DeadlineExceeded):
			index, reason, level = 1, "deadline_exceeded", slog.LevelWarn
		case errors.As(err, &failure):
			switch failure.Kind() {
			case InputTooLarge, TooLarge, TooManyFragments, ReferenceLimit, ReadLimit, ProviderLimit:
				index, reason, level = 2, "capacity", slog.LevelWarn
			case InvalidID, InvalidEncoding, InvalidLimit, InvalidContext, InvalidReference, InvalidReader, InvalidProvider, MissingProvider, NoFragments:
				index, reason = 3, "invalid_source"
			case Unsupported:
				index, reason = 4, "unsupported"
			case SourceChanged:
				index, reason, level = 5, "source_changed", slog.LevelWarn
			default:
				index, reason = 6, "source_or_material_failed"
			}
		default:
			index, reason = 6, "source_or_material_failed"
		}
		if decision := secretSourceFaults[index].Failure(); decision.Emit {
			secretLogger.Log(context.Background(), level, "secret sources rejected", "operation", "secret_sources_reject", "reason", reason, "read_calls", calls, "closed_files", files, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range secretSourceFaults {
		if decision := secretSourceFaults[index].Recovery(); decision.Emit {
			secretLogger.Info("secret sources accepted after rejection", "operation", "secret_sources_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	secretLogger.Info("secret sources completed", "operation", "secret_sources_complete", "sources", sources, "closed_files", files, "read_calls", calls)
}
