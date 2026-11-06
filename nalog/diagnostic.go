package nalog

import (
	"errors"
	"io"
	"log/slog"
	"os"
	"runtime"
	"sync/atomic"
	"syscall"
	"time"
)

// DiagnosticStats 分别记录独立诊断的完整写入和失败，不包含尚未返回的同步调用。
type DiagnosticStats struct {
	Written uint64
	Failed  uint64
}

var diagnosticWritten atomic.Uint64
var diagnosticFailed atomic.Uint64

// DiagnosticSnapshot 业务作用：在 stderr 不可写时仍提供有限的诊断失败计数。
// 参数说明: 无。
// 返回：各计数的独立快照，不代表多个并发调用之间的原子截面。
func DiagnosticSnapshot() DiagnosticStats {
	return DiagnosticStats{
		Written: diagnosticWritten.Load(),
		Failed:  diagnosticFailed.Load(),
	}
}

// Diagnostic 业务作用：在文件输出故障或关闭期间提供独立同步诊断，避免递归投递到失败队列。
// 参数说明：
// - level：事件级别，普通业务日志应使用 For 创建的 logger。
// - component：固定组件名。
// - operation：固定操作名。
// - reason：稳定结果或错误分类，不传入原始错误、凭据或正文。
// - attrs：经过选择的关联字段，调用期间保持稳定。
// 返回：向 stderr 完整写入时为 nil；失败直接返回，不重试、不递归记录。
func Diagnostic(level Level, component, operation, reason string, attrs ...slog.Attr) (result error) {
	defer func() {
		if result != nil {
			diagnosticFailed.Add(1)
		} else {
			diagnosticWritten.Add(1)
		}
	}()
	if !validTarget(component) || !validTarget(operation) || !validTarget(reason) || level == LevelOff {
		return ErrLogConfig
	}
	metadata := []slog.Attr{
		slog.String("component", component),
		slog.String("operation", operation),
		slog.String("reason", reason),
	}
	metadata = append(metadata, slog.Attr{
		Key:   "details",
		Value: slog.GroupValue(attrs...),
	})
	text, fields := encodeFields([]fieldSegment{{fields: freezeFields(metadata)}})
	var pcs [1]uintptr
	line := 0
	if runtime.Callers(2, pcs[:]) == 1 {
		_, line = runtimeCaller(pcs[0])
	}
	rc := renderCtx{
		now:    time.Now(),
		level:  level,
		logger: component,
		line:   line,
		msg:    "runtime diagnostic" + text,
	}
	state := outputSnapshot()
	pattern := state.pattern
	if pattern == nil {
		pattern = defaultCompiledPattern()
	}
	// 独立诊断不经过文件队列或级别过滤，否则输出故障可能被其自身状态隐藏。
	body, err := renderEvent(rc, "runtime diagnostic", fields, pattern, state.format, false)
	if err != nil {
		return err
	}
	if len(body) > asyncRecordLimit {
		return ErrLogRecord
	}
	n, err := os.Stderr.Write(body)
	if err == nil && n != len(body) {
		err = io.ErrShortWrite
	}
	return err
}

// logFailureReason 业务作用：把日志基础设施错误映射为有限类别，避免输出底层错误中的路径或正文。
// 参数说明：
// - err：实际错误或异步写入稳定哨兵。
// 返回：可安全关联诊断的固定原因名称，不调用 Error 获取原始消息。
func logFailureReason(err error) string {
	switch {
	case errors.Is(err, ErrLogFull), errors.Is(err, ErrPatternLimit):
		return "capacity_exhausted"
	case errors.Is(err, ErrLogRecord):
		return "record_too_large"
	case errors.Is(err, ErrLogClosed):
		return "admission_closed"
	case errors.Is(err, ErrLogBusy):
		return "transition_busy"
	case errors.Is(err, ErrUnsupportedFilter):
		return "unsupported_filter"
	case errors.Is(err, ErrInvalidLevel), errors.Is(err, ErrInvalidFormat), errors.Is(err, ErrInvalidPattern), errors.Is(err, ErrEmptyDir), errors.Is(err, ErrLogConfig), errors.Is(err, ErrInvalidPathPolicy):
		return "invalid_configuration"
	case errors.Is(err, ErrInvalidSize), errors.Is(err, ErrSizeOverflow), errors.Is(err, ErrZeroMaxFileSize), errors.Is(err, ErrZeroTotalSizeCap), errors.Is(err, ErrNegativeMaxHistoryDays), errors.Is(err, ErrMissingAppName):
		return "invalid_configuration"
	case errors.Is(err, ErrLogWritePanic), errors.Is(err, ErrLogClosePanic):
		return "execution_panicked"
	case errors.Is(err, ErrLogWriteExited), errors.Is(err, ErrLogCloseExited):
		return "execution_exited"
	case errors.Is(err, io.ErrShortWrite):
		return "short_write"
	case errors.Is(err, os.ErrPermission):
		return "permission_denied"
	case errors.Is(err, os.ErrNotExist):
		return "path_missing"
	case errors.Is(err, syscall.ENOSPC):
		return "disk_full"
	case errors.Is(err, errArchiveIndex):
		return "archive_sequence_exhausted"
	case errors.Is(err, errArchiveExists):
		return "archive_name_occupied"
	default:
		return "io_failed"
	}
}

// reportLogCondition 业务作用：按固定来源限频报告故障，并在实际成功后记录恢复。
// 参数说明：
// - gate：该来源独占或并发共享的有限故障窗口。
// - operation：固定操作名。
// - source：info/error 等有限来源名。
// - level：故障风险等级。
// - err：实际失败原因，nil 表示已有成功证据。
// 返回：无返回值；独立诊断失败不递归，业务结果和 owner 责任保持不变。
func reportLogCondition(gate *EventGate, operation, source string, level Level, err error) {
	var decision EventDecision
	reason := "recovered"
	if err != nil {
		decision = gate.Failure()
		reason = logFailureReason(err)
	} else {
		decision = gate.Recovery()
		level = LevelInfo
	}
	if decision.Emit {
		_ = Diagnostic(level, "nalog", operation, reason,
			slog.String("source", source),
			slog.Uint64("suppressed", decision.Suppressed),
			slog.Uint64("event_sequence", decision.Sequence),
		)
	}
}
