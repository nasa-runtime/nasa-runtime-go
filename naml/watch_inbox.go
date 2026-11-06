package naml

import (
	"context"
	"log/slog"
	"sync"

	"nasa/nalog"
)

// WatchReason 是监听适配器确认的有限重扫原因，不携带路径或后端错误正文。
type WatchReason string

const (
	WatchChanged      WatchReason = "changed"
	WatchRescan       WatchReason = "rescan"
	WatchBackendError WatchReason = "backend_error"
)

// WatchSignalReport 只描述尚未确认的观察信号，不是后端健康或业务配置应用状态。
type WatchSignalReport struct {
	OwnerID      uint64
	Sequence     uint64
	Pending      bool
	Changed      bool
	Rescan       bool
	BackendError bool
	Exhausted    bool
}

// WatchNotice 是一次只读观察票据，只有对应实例和当前序号才能确认处理完成。
type WatchNotice struct {
	report WatchSignalReport
}

// WatchInbox 以固定状态和一个唤醒槽合并重扫需求，不启动后台任务，使用后不可复制。
type WatchInbox struct {
	mu         sync.Mutex
	id         uint64
	wake       chan struct{}
	state      WatchSignalReport
	reasons    [3]nalog.EventGate
	reject     [3]nalog.EventGate
	exhaustion nalog.EventGate
}

// NewWatchInbox 业务作用：为一个观察控制器建立有界唤醒入口，避免事件突发变成无界路径队列或任务。
// 参数说明: 无。
// 返回：没有待处理事件的独立实例，唤醒容量固定为1，不持有来源、监听句柄或 goroutine。
func NewWatchInbox() *WatchInbox {
	id := configSequence.Add(1)
	result := &WatchInbox{
		id:    id,
		wake:  make(chan struct{}, 1),
		state: WatchSignalReport{OwnerID: id},
	}
	configLogger.Info("configuration watch inbox prepared", "operation", "watch_inbox_prepare", "owner_id", id)
	return result
}

// Notify 业务作用：在任何日志等待前保留重扫原因和新序号，重复事件只合并唤醒而不丢失确认边界。
// 参数说明：
// - reason：相关变化、需全量重扫或后端故障之一；未知后端事件应由适配器转换为 WatchRescan。
// 返回：成功时事件已保留；非法原因拒绝。序号耗尽返回 Limit，但永久保留重扫状态，必须更换实例。
func (i *WatchInbox) Notify(reason WatchReason) error {
	if i == nil || i.id == 0 {
		return &ConfigError{kind: Invalid}
	}
	index, level := 0, slog.LevelInfo
	switch reason {
	case WatchChanged:
	case WatchRescan:
		index, level = 1, slog.LevelWarn
	case WatchBackendError:
		index, level = 2, slog.LevelError
	default:
		i.mu.Lock()
		decision := i.reject[0].Failure()
		i.mu.Unlock()
		if decision.Emit {
			configLogger.Error("configuration watch signal rejected", "operation", "watch_inbox_reject", "owner_id", i.id, "reason", "invalid_reason", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return &ConfigError{kind: Invalid}
	}
	i.mu.Lock()
	// 序号不能回绕，否则重扫前的旧票据可能清除新事件；耗尽后只允许更换实例恢复确认能力。
	if i.state.Sequence == ^uint64(0) {
		i.state.Exhausted = true
		i.state.Rescan = true
	} else {
		i.state.Sequence++
	}
	i.state.Pending = true
	switch reason {
	case WatchChanged:
		i.state.Changed = true
	case WatchRescan:
		i.state.Rescan = true
	case WatchBackendError:
		i.state.BackendError = true
	}
	i.pokeLocked()
	state := i.state
	decision := i.reasons[index].Failure()
	recovered := i.reject[0].Recovery()
	var exhausted nalog.EventDecision
	if state.Exhausted {
		exhausted = i.exhaustion.Failure()
	}
	i.mu.Unlock()
	if recovered.Emit {
		configLogger.Info("configuration watch signal reason observed valid", "operation", "watch_inbox_recovered", "owner_id", i.id, "category", 0, "state_sequence", state.Sequence, "suppressed", recovered.Suppressed, "event_sequence", recovered.Sequence)
	}
	if decision.Emit {
		configLogger.Log(context.Background(), level, "configuration watch signal retained", "operation", "watch_inbox_signal", "owner_id", i.id, "reason", string(reason), "state_sequence", state.Sequence, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	if exhausted.Emit {
		configLogger.Warn("configuration watch signal sequence exhausted", "operation", "watch_inbox_exhausted", "owner_id", i.id, "state_sequence", state.Sequence, "suppressed", exhausted.Suppressed, "event_sequence", exhausted.Sequence)
	}
	if state.Exhausted {
		return &ConfigError{kind: Limit}
	}
	return nil
}

// pokeLocked 业务作用：只保留一个合并唤醒，消费唤醒不会代替状态确认。
// 参数说明: 无。
// 返回：在持有实例锁时非阻塞写入提示；已有提示时保留现有槽，不分配事件队列。
func (i *WatchInbox) pokeLocked() {
	select {
	case i.wake <- struct{}{}:
	default:
	}
}

// Snapshot 业务作用：在完整重扫开始前取得确认票据，随后到达的事件将具有不同序号。
// 参数说明: 无。
// 返回：包含待处理原因的独立快照；nil 或未初始化实例为零票据，不确认或消费任何事件。
func (i *WatchInbox) Snapshot() WatchNotice {
	if i == nil || i.id == 0 {
		return WatchNotice{}
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	return WatchNotice{report: i.state}
}

// Wake 业务作用：提供单个控制器可等待的合并提示，不把读取 channel 当作完成重扫。
// 参数说明: 无。
// 返回：容量为1且不会关闭的只读 channel；nil 或未初始化实例为 nil，控制器退出由宿主 context 决定。
func (i *WatchInbox) Wake() <-chan struct{} {
	if i == nil || i.id == 0 {
		return nil
	}
	return i.wake
}

// Acknowledge 业务作用：仅在本轮完整重扫成功且期间没有新事件时解除待处理状态。
// 参数说明：
// - notice：重扫开始前由同一实例 Snapshot 取得的票据；失败或未完成重扫不得调用本方法。
// 返回：票据仍为当前且未耗尽时为 true；过期、跨实例、空票据或永久重扫状态为 false，待处理需求继续保留。
func (i *WatchInbox) Acknowledge(notice WatchNotice) bool {
	if i == nil || i.id == 0 {
		return false
	}
	i.mu.Lock()
	index, reason, level := 1, "invalid_notice", slog.LevelError
	valid := notice.report.OwnerID == i.id && notice.report.Pending
	if valid {
		index, reason, level = 2, "new_events", slog.LevelInfo
		if i.state.Exhausted {
			reason, level = "sequence_exhausted", slog.LevelWarn
		} else if !i.state.Pending {
			reason = "already_acknowledged"
		}
	}
	// 检查与清除必须同锁完成；只清除读过的序号，不能抹掉重扫期间到达的变化或故障。
	if !valid || !i.state.Pending || notice.report.Sequence != i.state.Sequence || i.state.Exhausted {
		if i.state.Pending {
			i.pokeLocked()
		}
		sequence := i.state.Sequence
		decision := i.reject[index].Failure()
		i.mu.Unlock()
		if decision.Emit {
			configLogger.Log(context.Background(), level, "configuration watch acknowledgement declined", "operation", "watch_inbox_ack_reject", "owner_id", i.id, "reason", reason, "state_sequence", sequence, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return false
	}
	i.state.Pending = false
	i.state.Changed = false
	i.state.Rescan = false
	i.state.BackendError = false
	select {
	case <-i.wake:
	default:
	}
	var decisions [3]nalog.EventDecision
	for index := range i.reasons {
		decisions[index] = i.reasons[index].Recovery()
	}
	var recovered [3]nalog.EventDecision
	for index := 1; index < len(i.reject); index++ {
		recovered[index] = i.reject[index].Recovery()
	}
	state := i.state
	i.mu.Unlock()
	for index, decision := range recovered {
		if decision.Emit {
			configLogger.Info("configuration watch acknowledgement observed current", "operation", "watch_inbox_recovered", "owner_id", i.id, "category", index, "state_sequence", state.Sequence, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	for index, decision := range decisions {
		if decision.Emit {
			// 确认只说明这些信号已完成补读，不得把它记录成监听后端健康或业务配置已应用。
			configLogger.Info("configuration watch signals acknowledged", "operation", "watch_inbox_ack", "owner_id", i.id, "category", index, "state_sequence", state.Sequence, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	return true
}
