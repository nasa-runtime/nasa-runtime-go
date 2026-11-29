package redis

import (
	"strconv"
	"unicode/utf8"

	"nasa/nasched"
)

type runLogEvent struct {
	task      string
	id        string
	node      string
	fireAt    int64
	phase     string
	outcome   string
	elapsedMS int64
	textBytes int
}

// encodeRunLogEvent 业务作用：在有限文字预算内固定调度运行事件的跨端字段。
// 参数说明：
// - event：来自原调度的稳定身份、阶段和结局。
// 返回：适合队列的有限载荷；非法阶段、非法结局或文本超限时不可入队。
func encodeRunLogEvent(event nasched.RunEvent) (runLogEvent, bool) {
	remaining := maxRunLogEventBytes
	for _, field := range []string{event.Task, event.ID, event.Node} {
		if len(field) > remaining || !utf8.ValidString(field) {
			return runLogEvent{}, false
		}
		remaining -= len(field)
	}
	record := runLogEvent{
		task:      event.Task,
		id:        event.ID,
		node:      event.Node,
		fireAt:    event.FireAtMS,
		textBytes: maxRunLogEventBytes - remaining,
	}
	switch event.Phase {
	case nasched.RunStarted:
		record.phase = "started"
	case nasched.RunFinished:
		record.phase = "finished"
		record.elapsedMS = event.Elapsed.Milliseconds()
		record.outcome = runLogStatus(event.Status)
		if record.outcome == "" || event.Elapsed < 0 {
			return runLogEvent{}, false
		}
	case nasched.RunSkipped:
		record.phase = "skipped"
		record.outcome = runLogSkip(event.Skip)
		if record.outcome == "" {
			return runLogEvent{}, false
		}
	default:
		return runLogEvent{}, false
	}
	return record, true
}

// fields 业务作用：交付原 Stream 顺序的运行事件字段，供 Redis 分析与跨端读取。
// 参数说明: 无。
// 返回：固定核心字段和该阶段专属字段；不携带任意错误消息或业务参数。
func (r runLogEvent) fields() []any {
	result := []any{
		"task", r.task,
		"id", r.id,
		"node", r.node,
		"fire_at", strconv.FormatInt(r.fireAt, 10),
		"phase", r.phase,
	}
	switch r.phase {
	case "finished":
		result = append(result, "status", r.outcome, "elapsed_ms", strconv.FormatInt(r.elapsedMS, 10))
	case "skipped":
		result = append(result, "reason", r.outcome)
	}
	return result
}

// runLogStatus 业务作用：把内部结局映射到运行事件的稳定状态值。
// 参数说明：
// - status：原任务结束时的有限结果。
// 返回：已登记的状态串；未知状态返回空值。
func runLogStatus(status nasched.RunStatus) string {
	switch status {
	case nasched.RunSucceeded:
		return "Success"
	case nasched.RunFailed:
		return "Failed"
	case nasched.RunTimedOut:
		return "TimedOut"
	case nasched.RunPanicked:
		return "Panicked"
	case nasched.RunCanceled:
		return "Canceled"
	case nasched.RunWorkerExited:
		return "WorkerExited"
	default:
		return ""
	}
}

// runLogSkip 业务作用：把未执行原因映射到稳定 Stream 取值。
// 参数说明：
// - reason：原调度认定的有限拒绝原因。
// 返回：已登记的原因串；未知原因返回空值。
func runLogSkip(reason nasched.SkipReason) string {
	switch reason {
	case nasched.SkipNotLeader:
		return "NotLeader"
	case nasched.SkipInFlightLimit:
		return "InflightLimit"
	case nasched.SkipClaimLost:
		return "ClaimLost"
	case nasched.SkipClaimError:
		return "ClaimError"
	case nasched.SkipAdmission:
		return "Admission"
	case nasched.SkipCanceled:
		return "Canceled"
	case nasched.SkipExecutorUnavailable:
		return "ExecutorUnavailable"
	default:
		return ""
	}
}
