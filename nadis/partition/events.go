package partition

import (
	"context"
	"time"
)

// events.go —— coordinator 事件归约（对照 Rust runtime/coordinator.rs handle_event）。
// coordinator 独占写 slots；WorkFinished/Recovery 按 generation 幂等过滤迟到事件。

func (c *PollCoordinator) handleEvent(ctx context.Context, slots map[uint32]*claimSlot, ev event, shutdownAck *chan struct{}) {
	switch ev.kind {
	case evWorkFinished:
		c.onWorkFinished(slots, ev)
	case evClaimAcquired:
		c.onClaimAcquired(ctx, slots, ev)
	case evRecoveryFinished:
		c.onRecoveryFinished(slots, ev)
	case evOrphansClaimed:
		c.onOrphansClaimed(slots, ev)
	case evReleaseExcess:
		c.onReleaseExcess(slots, ev)
	case evParkResolved:
		c.onParkResolved(slots, ev)
	case evShutdown:
		*shutdownAck = ev.done // drain 完成后在主循环 close
	}
}

func (c *PollCoordinator) onWorkFinished(slots map[uint32]*claimSlot, ev event) {
	s, ok := slots[ev.p]
	if !ok || s.state != stateInFlight || s.generation != ev.generation {
		return // 已释放/换代：迟到事件，忽略
	}
	switch ev.outcome {
	case outcomeAcked:
		s.retryAttempt = 0
		s.state = stateReady
	case outcomeFailed:
		// 失败 → RetryBackoff：指数退避（200ms × 2^(n-1)，封顶 5s）。
		s.retryAttempt++
		shift := s.retryAttempt
		if shift < 1 {
			shift = 1
		}
		if shift > 6 {
			shift = 6
		}
		backoff := 200 * (uint64(1) << (shift - 1))
		if backoff > 5000 {
			backoff = 5000
		}
		s.state = stateRetryBackoff
		s.retryIDs = ev.ids
		s.until = time.Now().Add(time.Duration(backoff) * time.Millisecond)
	case outcomeLostOwnership:
		delete(slots, ev.p)
		if s.workerCancel != nil {
			s.workerCancel()
		}
		if s.recoveryCancel != nil {
			s.recoveryCancel()
		}
		c.removeOwnerCtx(ev.p)
		go func(g *LockGuard) {
			bg, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = g.Unlock(bg)
		}(s.guard)
		c.removeClaimed(ev.p)
	}
}

func (c *PollCoordinator) onClaimAcquired(ctx context.Context, slots map[uint32]*claimSlot, ev event) {
	p := ev.p
	if _, exists := slots[p]; exists {
		// 重复抢占（理论不可达：锁互斥）；释放多余 guard。
		go func(g *LockGuard) {
			bg, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = g.Unlock(bg)
		}(ev.guard)
		return
	}
	// V2：获取本分区任期 stamp（新任期使旧 owner 迟到 ACK 被 STALE 拒绝）。
	var stamp *fencingStamp
	if c.fenceMeta != nil {
		st, err := acquireStamp(ctx, c.client, c.layout, c.fenceMeta, p)
		if err != nil {
			go releaseGuard(ev.guard)
			return // fence 未就绪即 fail-closed
		}
		stamp = st
	}
	// 归约 disposition marker + parked index（spawn worker 之前，便于 fail-closed 放弃接管）。
	dispo, err := takeoverDisposition(ctx, c.client, c.layout, p)
	if err != nil {
		go releaseGuard(ev.guard)
		return // 读失败 fail-closed
	}
	initial := stateRecovering
	parkID := ""
	switch dispo.kind {
	case takeoverNotParked:
		initial = stateRecovering
	case takeoverFrozen:
		initial = stateParked
		parkID = dispo.parkID
	case takeoverAutoResumeDlq:
		// auto-DLQ 在途：自动续作 DLQ 发布到终态。
		counter := uint64(0)
		if stamp != nil {
			counter = stamp.counter
		}
		fk, round, nonce := c.fenceFields()
		lease := &ownerLease{
			partition: p, operationID: dispo.operationID, holder: ev.guard.Holder(),
			lockKey: ev.guard.LockKey(), fenceKey: fk, round: round, nonce: nonce, counter: counter,
		}
		if _, derr := dlqFromParked(ctx, c.client, c.layout, p, lease); derr == nil {
			initial = stateRecovering
		} else {
			initial = stateParked
			parkID = dispo.parkID
		}
	case takeoverInconsistent:
		go releaseGuard(ev.guard)
		return // fail-closed 放弃接管
	}

	// owner 凭据登记。
	holder := ev.guard.Holder()
	counter := uint64(0)
	if stamp != nil {
		counter = stamp.counter
	}
	c.putOwnerCtx(p, ownerCtx{holder: holder, counter: counter})

	// 预先建消费者组（MKSTREAM，start "0"，BUSYGROUP 忽略）。
	// 【为什么必须在这里建组】XAUTOCLAIM(recoverPEL) 与 XREADGROUP 都要求组先存在。
	// 若把建组只放在 poll 的 NOGROUP 懒建分支，新流上接管首步的 recoverPEL 会在不存在的组上
	// 反复 NOGROUP 失败、按 fail-closed 无限重试，slot 永远卡在 Recovering，永不进入 `>` poll
	// → 消息永不被消费。故接管时立即建组（幂等：已存在返回 BUSYGROUP，忽略）。
	_ = c.client.XGroupCreateMkStream(ctx, c.layout.Stream(p), c.layout.Group(), "0").Err()

	// 建串行 worker（mailbox 容量 1）。
	// 【ctx 父级必须是 Background，不能是 bgCtx】两阶段停机：阶段① bgCancel 停后台任务（心跳/未来的
	// control/sweep/rebalance），此时 coordinator 仍持锁运行、worker 仍须能跑完在途批次并发 WorkFinished，
	// 阶段② cancel(coordCtx) 才进 drain 等 InFlight 归零。若 worker 挂 bgCtx，阶段①就会杀掉 worker →
	// drain 永远等不到 WorkFinished、退化为"丢弃在途批次"。worker 只应被自己的 wcancel 取消
	// （drainAndExit / 让出 / 失锁），对齐 Rust 的独立 worker_cancel（非 bg_cancel）。
	wctx, wcancel := context.WithCancel(context.Background())
	workCh := make(chan workBatch, 1)
	workerDone := make(chan struct{})
	s := &claimSlot{
		state: initial, guard: ev.guard, workCh: workCh,
		workerCancel: wcancel, workerDone: workerDone,
		generation: 0, stamp: stamp, parkID: parkID,
	}
	go c.workerLoop(wctx, p, holder, stamp, workCh, workerDone)
	slots[p] = s
	c.addClaimed(p)

	if initial == stateRecovering {
		c.spawnRecovery(slots, p, 0)
	}
}

func (c *PollCoordinator) onRecoveryFinished(slots map[uint32]*claimSlot, ev event) {
	s, ok := slots[ev.p]
	if !ok || s.state != stateRecovering || s.generation != ev.generation {
		return
	}
	if len(ev.ids) == 0 {
		s.state = stateReady
		return
	}
	// 收编到的 PEL 交 RetryBackoff（1s 平滑首投，避免重投风暴）。
	s.state = stateRetryBackoff
	s.retryIDs = ev.ids
	s.retryAttempt = 0
	s.until = time.Now().Add(time.Second)
}

func (c *PollCoordinator) onOrphansClaimed(slots map[uint32]*claimSlot, ev event) {
	if len(ev.ids) == 0 {
		return
	}
	s, ok := slots[ev.p]
	if !ok {
		return
	}
	if (s.state == stateReady || s.state == stateBackoff) && s.generation == ev.generation {
		s.state = stateRetryBackoff
		s.retryIDs = ev.ids
		s.retryAttempt = 0
		s.until = time.Now().Add(time.Second)
	}
}

func (c *PollCoordinator) onReleaseExcess(slots map[uint32]*claimSlot, ev event) {
	// 只挑明确可安全迁移的 Ready/Backoff（RetryBackoff/Parked/Recovering/InFlight 都不可让出）。
	var victims []uint32
	for p, s := range slots {
		if s.state == stateReady || s.state == stateBackoff {
			victims = append(victims, p)
			if len(victims) >= ev.n {
				break
			}
		}
	}
	released := false
	for _, p := range victims {
		s := slots[p]
		delete(slots, p)
		if s.workerCancel != nil {
			s.workerCancel()
		}
		if s.recoveryCancel != nil {
			s.recoveryCancel()
		}
		c.removeOwnerCtx(p)
		released = true
		// 让出：等 worker/recovery 退出（短 deadline）再 unlock。
		deadline := time.Now().Add(500 * time.Millisecond)
		waitChan(s.workerDone, deadline)
		waitChan(s.recoveryDone, deadline)
		bg, cancel := context.WithDeadline(context.Background(), deadline)
		_ = s.guard.Unlock(bg)
		cancel()
		c.removeClaimed(p)
	}
	// 锁真正释放之后才 pub wake（让兄弟立刻抢到）。
	if released {
		bg, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = c.client.Publish(bg, c.layout.Wake(), "").Err()
		cancel()
	}
}

func (c *PollCoordinator) onParkResolved(slots map[uint32]*claimSlot, ev event) {
	// resume/drop/dlq 完成后**不直接 Ready**：先 Recovering 收编当前 PEL（含 retryable 子集），收编完才 Ready。
	s, ok := slots[ev.p]
	if !ok || s.state != stateParked {
		return
	}
	s.generation++
	s.retryAttempt = 0
	s.state = stateRecovering
	c.spawnRecovery(slots, ev.p, s.generation)
}

// spawnRecovery 起 PEL 收编协程（XAUTOCLAIM min_idle=0），完成经 RecoveryFinished 回灌。
func (c *PollCoordinator) spawnRecovery(slots map[uint32]*claimSlot, p uint32, generation uint64) {
	s := slots[p]
	if s == nil {
		return // 防御：分区无 slot（理论不可达——各调用点已确保 slot 存在）；避免下方 nil 解引用 panic
	}
	// 防御：若上一个 recovery 仍在跑（理论不可达——各调用点进入时分区无活跃 recovery），先取消它，
	// 避免覆写 recoveryCancel 后旧 goroutine 失控游离。
	if s.recoveryCancel != nil {
		s.recoveryCancel()
	}
	// ctx 父级同 worker：用 Background 而非 bgCtx，使 recovery 不被阶段① bgCancel 杀，
	// 只由 drainAndExit/让出/失锁 经 recoveryCancel 取消（解锁前 drain 等其退出，防迟到 XAUTOCLAIM 改已解锁分区 PEL）。
	rctx, rcancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	s.recoveryCancel = rcancel
	s.recoveryDone = done
	go func() {
		defer close(done)
		ids := c.recoverPEL(rctx, p)
		if rctx.Err() == nil {
			select {
			case c.eventCh <- event{kind: evRecoveryFinished, p: p, generation: generation, ids: ids}:
			case <-rctx.Done(): // 发送途中被取消（drain/让出）→ 放弃回灌
			}
		}
	}()
}

// fenceFields 返回 (fenceKey, round, nonce)（JavaV1 → 全空/0）。
func (c *PollCoordinator) fenceFields() (string, uint64, string) {
	if c.fenceMeta == nil {
		return "", 0, ""
	}
	return fenceKey(c.layout), c.fenceMeta.round, c.fenceMeta.nonce
}

func releaseGuard(g *LockGuard) {
	bg, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = g.Unlock(bg)
}
