package naauthz

import (
	"context"
	"log/slog"

	"nasa/nalog"
)

var objectLogger = nalog.For("naauthz")
var objectFaults [8]nalog.EventGate

// observeObject 业务作用：按有限类别记录对象调用、容量及等待状态，诊断不展开主体、对象或provider错误正文。
// 参数说明：
// - err：组件固定结果；nil代表后续调用实际正常完成，不能证明先前拒绝请求已成功。
// 返回：取消INFO、期限及容量/关闭拒绝WARN、provider失败ERROR；正常拒绝静默，后续正常完成记录恢复及抑制数。
func observeObject(err error) {
	if err == ErrObjectDenied {
		return
	}
	if err != nil {
		index, reason, level := 5, "provider_failed", slog.LevelError
		switch err {
		case context.Canceled:
			index, reason, level = 0, "canceled", slog.LevelInfo
		case ErrObjectTimedOut, context.DeadlineExceeded:
			index, reason, level = 1, "timed_out", slog.LevelWarn
		case ErrObjectCapacity:
			index, reason, level = 2, "capacity", slog.LevelWarn
		case ErrObjectClosed:
			index, reason, level = 3, "closed", slog.LevelWarn
		case ErrObjectClose:
			index, reason = 4, "close_failed"
		case ErrObjectInvalid:
			index, reason, level = 6, "invalid_declaration", slog.LevelWarn
		case ErrObjectUnavailable:
			index, reason, level = 7, "provider_unavailable", slog.LevelWarn
		}
		if decision := objectFaults[index].Failure(); decision.Emit {
			objectLogger.Log(context.Background(), level, "object authorization operation rejected", "operation", "object_authorization", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range objectFaults {
		if decision := objectFaults[index].Recovery(); decision.Emit {
			objectLogger.Info("object authorization subsequent call completed", "operation", "object_authorization_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}
