package napp

import "errors"

// FailureHistoryLimit 是应用保留的独立失败引用上限，首条始终保留，其余位置保存最近的失败。
const FailureHistoryLimit = 64

// ErrFailureHistoryTruncated 表示中间失败已被省略，不能把 errors.Is 未命中解释为该失败从未发生。
var ErrFailureHistoryTruncated = errors.New("napp: failure history truncated")

type failureHistory struct {
	entries [FailureHistoryLimit]error
	count   int
	total   uint64
	dropped uint64
}

// add 业务作用：以固定引用容量保留首因和最近失败，不递归拼接历史错误树。
// 参数说明：
// - err：本次失败；nil 不计数，不调用输入的 Error/Is/Unwrap 方法。
// 返回：本次是否丢弃了较早的中间记录；计数饱和，调用方负责同步，不限制单个输入错误自身的对象图。
func (history *failureHistory) add(err error) bool {
	if err == nil {
		return false
	}
	if history.total != ^uint64(0) {
		history.total++
	}
	if history.count < FailureHistoryLimit {
		history.entries[history.count] = err
		history.count++
		return false
	}
	// 首因不被后续关闭失败覆盖；仅替换中间最早的引用，避免重试次数决定常驻历史大小。
	copy(history.entries[1:], history.entries[2:])
	history.entries[FailureHistoryLimit-1] = err
	if history.dropped != ^uint64(0) {
		history.dropped++
	}
	return true
}

// snapshot 业务作用：为一次观察构造独立且有限的错误集合，不让后续记录改变已返回报告。
// 参数说明: 无。
// 返回：保留的原错误及可选截断标记；没有失败时为 nil，不格式化调用方的错误。
func (history *failureHistory) snapshot() error {
	if history.count == 0 {
		return nil
	}
	entries := make([]error, 0, history.count+1)
	entries = append(entries, history.entries[:history.count]...)
	if history.dropped > 0 {
		entries = append(entries, ErrFailureHistoryTruncated)
	}
	return errors.Join(entries...)
}

// recordFailure 业务作用：在应用状态锁内记录一次失败，保留有界原始引用供有权调用者观察。
// 参数说明：
// - err：阶段或关键 owner 的失败，不做去重。
// 返回：本次是否丢弃历史记录；不执行日志，调用方须先保证业务保护再报告截断事件。
func (a *Application) recordFailure(err error) bool {
	a.mu.Lock()
	truncated := a.failures.add(err)
	a.mu.Unlock()
	return truncated
}

// observeFailureHistory 业务作用：有界观察历史省略，避免把不完整错误集合当作完整失败证据。
// 参数说明：
// - truncated：本次是否丢弃记录，false 不产生事件。
// 返回：按固定来源输出 WARN 与累计计数；不改变历史或关闭资格，不持应用锁执行 I/O。
func (a *Application) observeFailureHistory(truncated bool) {
	if !truncated {
		return
	}
	decision := a.historyFault.Failure()
	if !decision.Emit {
		return
	}
	a.mu.Lock()
	total, dropped := a.failures.total, a.failures.dropped
	a.mu.Unlock()
	a.logger.Warn("application failure history bounded", "operation", "failure_history", "reason", "history_truncated", "failures", total, "dropped_failures", dropped, "retained_limit", FailureHistoryLimit, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
}
