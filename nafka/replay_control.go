package nafka

import (
	"context"
	"errors"
	"slices"
	"time"
)

// Status 业务作用：查看任务当前控制状态、实际工作量和最后确认的持久进度。
// 参数说明: 无。
// 返回：独立快照。空句柄返回带 ErrClosed 的终态。
func (h *ReplayHandle) Status() ReplayStatus {
	if h == nil || h.task == nil {
		return ReplayStatus{
			State: ReplayFailed,
			Err:   ErrClosed,
		}
	}
	t := h.task
	t.mu.Lock()
	defer t.mu.Unlock()
	value := t.status
	if value.Checkpoint != nil {
		checkpoint := *value.Checkpoint
		checkpoint.Positions = slices.Clone(checkpoint.Positions)
		value.Checkpoint = &checkpoint
	}
	switch {
	case t.finished:
		switch {
		case value.Err != nil:
			value.State = ReplayFailed
		case value.Checkpoint != nil && value.Checkpoint.Complete():
			value.State = ReplayCompleted
		default:
			value.State = ReplayCancelled
		}
	case t.stopping:
		value.State = ReplayStopping
	case !t.initialized:
		value.State = ReplayStarting
	case t.paused && t.active != 0:
		value.State = ReplayPausing
	case t.paused:
		value.State = ReplayPaused
	default:
		value.State = ReplayRunning
	}
	return value
}

// Pause 业务作用：停止新回放记录进入处理，让之前实际接纳的回调和进度确认继续排干。
// 参数说明: 无。
// 返回：命令后的状态；已有回调时先进入 Pausing。
func (h *ReplayHandle) Pause() ReplayStatus {
	return h.setPaused(true)
}

// Resume 业务作用：重新开放已暂停任务的准入，仍使用原冻结范围。
// 参数说明: 无。
// 返回：命令后的状态；停止或退出的任务不能重新开始。
func (h *ReplayHandle) Resume() ReplayStatus {
	return h.setPaused(false)
}

// setPaused 业务作用：将暂停或恢复与所有分区的下一次准入串行化。
// 参数说明：
// - paused：是否暂停新的实际处理。
// 返回：关闭状态保持不变，其余返回更新后的独立状态。
func (h *ReplayHandle) setPaused(paused bool) ReplayStatus {
	if h != nil && h.task != nil {
		t := h.task
		t.mu.Lock()
		if !t.stopping && !t.finished {
			t.paused = paused
			t.signalLocked()
		}
		t.mu.Unlock()
	}
	return h.Status()
}

// Cancel 业务作用：永久停止新的业务准入并通知正在运行的回调。
// 参数说明: 无。
// 返回：当前状态；在途业务和持久资源真实退出后才进入终态。
func (h *ReplayHandle) Cancel() ReplayStatus {
	if h != nil && h.task != nil {
		h.task.stop()
	}
	return h.Status()
}

// Wait 业务作用：等待任务实际退出并返回最后已确认状态。
// 参数说明：
// - ctx：本次等待的上下文。
// 返回：当前快照及本次等待错误。业务或存储失败保留在状态，等待取消不撤销任务。
func (h *ReplayHandle) Wait(ctx context.Context) (ReplayStatus, error) {
	if h == nil || h.task == nil {
		return h.Status(), ErrClosed
	}
	if ctx == nil {
		return h.Status(), ErrReplayConfig
	}
	err := waitDone(ctx, h.task.done)
	return h.Status(), err
}

// stop 业务作用：释放各分区的准入等待，并通知当前实际任务停止服务。
// 参数说明: 无。
// 返回：无返回值。已确认外部成功仍可以完成其持久推进。
func (t *replayTask) stop() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.finished || t.stopping {
		return
	}
	t.stopping = true
	t.cancel()
	t.signalLocked()
}

// fail 业务作用：保留首个执行和存储失败，立即撤销后续副作用准入。
// 参数说明：
// - failure：执行失败的固定类别。
// - checkpointErr：当前错误涉及的持久状态分类。
// 返回：无返回值。失败不提前归还在途工作或独占权。
func (t *replayTask) fail(failure, checkpointErr error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.status.Err == nil {
		t.status.Err = failure
	}
	if t.status.CheckpointErr == nil {
		t.status.CheckpointErr = checkpointErr
	}
	t.stopping = true
	t.cancel()
	t.signalLocked()
}

// signalLocked 业务作用：唤醒等待回放控制变化的所有真实工作者。
// 参数说明: 无。
// 返回：无返回值。调用方持有控制锁并重新发布下一个等待信号。
func (t *replayTask) signalLocked() {
	close(t.changed)
	t.changed = make(chan struct{})
}

// finish 业务作用：在分区、原生客户端和独占存储全部退出后释放来源额度。
// 参数说明: 无。
// 返回：无返回值。同一任务能重新登记时原任务已经可以观察到完整终态。
func (t *replayTask) finish() {
	if target := t.destination; target != nil {
		// 真实 Kafka 回执、来源客户端与 lease 均已退出。先归还目标登记且不持有来源锁，避免两端互锁。
		target.transferMu.Lock()
		delete(target.incoming, t)
		target.transferMu.Unlock()
	}
	t.source.consumerMu.Lock()
	defer t.source.consumerMu.Unlock()
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.source.replays, t.plan.TaskID)
	t.source.replayWorkers -= t.workers
	t.finished = true
	t.cancel()
	t.signalLocked()
	close(t.done)
}

// published 业务作用：取得不受其它分区推进或调用方修改的最后确认快照。
// 参数说明: 无。
// 返回：已持久确认的任务快照，尚未接管时返回零值。
func (t *replayTask) published() ReplayCheckpoint {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.status.Checkpoint == nil {
		return ReplayCheckpoint{}
	}
	value := *t.status.Checkpoint
	value.Positions = slices.Clone(value.Positions)
	return value
}

// publishCheckpoint 业务作用：在读回真实持久证据后更新任务公开进度。
// 参数说明：
// - checkpoint：实际已经确认的完整 checkpoint。
// - processed：是否同时确认了一条实际原始记录，空洞推进时为 false。
// 返回：无返回值。状态快照拥有独立范围。
func (t *replayTask) publishCheckpoint(checkpoint ReplayCheckpoint, processed bool) {
	checkpoint.Positions = slices.Clone(checkpoint.Positions)
	t.mu.Lock()
	defer t.mu.Unlock()
	t.status.Checkpoint = &checkpoint
	if processed {
		t.status.Processed++
	}
}

// storageFailure 业务作用：禁止实际持久事实不完整时开启新的业务调用。
// 参数说明：
// - err：持久后端返回的进度或独占错误。
// 返回：同一任务明确取消时保留取消，其余返回回放存储错误并挂起责任。
func (t *replayTask) storageFailure(err error) error {
	if t.ctx.Err() != nil && errors.Is(err, context.Canceled) {
		return err
	}
	t.fail(ErrReplayCheckpoint, err)
	return ErrReplayCheckpoint
}

// verifyLease 业务作用：在真实业务调用前与持久推进串行复验当前租约。
// 参数说明: 无。
// 返回：当前 lease 有可证明的写权限时成功。
func (t *replayTask) verifyLease() error {
	t.persistMu.Lock()
	defer t.persistMu.Unlock()
	if t.blocked || t.lease == nil {
		return ErrReplayCheckpoint
	}
	ctx, cancel := context.WithTimeout(t.ctx, t.operation)
	defer cancel()
	_, err := replayCall(ErrCheckpointOutcomeUnknown, func() (struct{}, error) {
		return struct{}{}, t.lease.Verify(ctx)
	})
	if err != nil {
		if t.ctx.Err() == nil || !errors.Is(err, context.Canceled) {
			t.blocked = true
		}
		return t.storageFailure(err)
	}
	return nil
}

// advance 业务作用：在同一持久权威内合并各分区已完成的单调确认。
// 参数说明：
// - index：原冻结分区在完整向量中的下标。
// - next：该分区已经确定的下一位置。
// - processed：是否已完成原文处理。
// 返回：实际条件更新确认后成功。后端未知时禁止全部分区继续推进。
func (t *replayTask) advance(index int, next int64, processed bool) error {
	t.persistMu.Lock()
	defer t.persistMu.Unlock()
	if t.blocked || t.lease == nil {
		return ErrReplayCheckpoint
	}
	current := t.published()
	if next <= current.Positions[index].NextOffset {
		return nil
	}
	// 已接纳的业务成功仍需持久确认，取消只停止新业务，不丢弃已有成功。
	positions := slices.Clone(current.Positions)
	positions[index].NextOffset = next
	ctx, cancel := context.WithTimeout(context.Background(), t.operation)
	defer cancel()
	saved, err := replayCall(ErrCheckpointOutcomeUnknown, func() (ReplayCheckpoint, error) {
		return t.lease.Advance(ctx, current.Revision, positions)
	})
	if err == nil && (saved.Generation != current.Generation || saved.Revision != current.Revision+1 ||
		!current.SameContract(saved) || !slices.Equal(saved.Positions, positions)) {
		err = ErrCheckpointOutcomeUnknown
	}
	if err != nil {
		t.blocked = true
		return t.storageFailure(err)
	}
	t.publishCheckpoint(saved, processed)
	return nil
}

// releaseLease 业务作用：持有任务登记直到后端确认实际独占权已经退出。
// 参数说明: 无。
// 返回：无返回值。后端关闭失败时保留失败事实并继续等待实际释放。
func (t *replayTask) releaseLease() {
	if t.lease == nil {
		return
	}
	for {
		_, err := replayCall(ErrCheckpointOutcomeUnknown, func() (struct{}, error) {
			return struct{}{}, t.lease.Close()
		})
		if err == nil {
			t.lease = nil
			return
		}
		// 关闭未知时还不能授权新执行者，继续保留本次所有权责任直至确认。
		t.fail(ErrReplayCheckpoint, err)
		time.Sleep(100 * time.Millisecond)
	}
}
