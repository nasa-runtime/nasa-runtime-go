package partition

import (
	"context"
	"time"
)

// events.go —— coordinator 事件归约（对照 Rust runtime/coordinator.rs handle_event）。
// coordinator 独占写 slots；WorkFinished/Recovery 按 generation 幂等过滤迟到事件。

// handleEvent 业务作用: 由单一 coordinator 归约跨任务事件，避免并发修改分区状态。
// 参数说明:
//   - ctx: coordinator 关闭信号。
//   - slots: 当前持有分区状态表。
//   - ev: 待归约的事件。
//   - shutdownAck: 可选的停机完成通知。
//
// 返回: 无返回值；只推进事件对应的当前状态，迟到事件由各归约器拒绝。
func (c *PollCoordinator) handleEvent(ctx context.Context, slots map[uint32]*claimSlot, ev event, shutdownAck *chan struct{}) {
	defer ev.reservation.release()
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

// onWorkFinished 业务作用: 将本代批次结果推进为可读、待重投或失权状态。
// 参数说明:
//   - slots: 当前持有分区状态表。
//   - ev: 携带批次 generation 的完成事件。
//
// 返回: 无返回值；不匹配的完成事件不改变当前状态，成功 ID 不进入业务重投。
func (c *PollCoordinator) onWorkFinished(slots map[uint32]*claimSlot, ev event) {
	s, ok := slots[ev.p]
	if !ok || !eventMatchesClaim(s, ev) || s.state != stateInFlight || s.generation != ev.generation {
		return // 已释放/换代：迟到事件，忽略
	}
	switch ev.outcome {
	case outcomeAcked:
		s.retryAttempt = 0
		c.continueAfterBatch(slots, ev.p, s)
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
		releaseSlot(s)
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

// onClaimAcquired 业务作用: 接受已领取的分区 guard，准备持久状态后开放该任期 worker。
// 参数说明:
//   - ctx: coordinator 关闭信号。
//   - slots: 当前持有分区状态表。
//   - ev: 携带新 guard 的抢占结果。
//
// 返回: 无返回值；关闭、重复持有或证据不足时只释放 guard，不开放业务。
func (c *PollCoordinator) onClaimAcquired(ctx context.Context, slots map[uint32]*claimSlot, ev event) {
	p := ev.p
	// 停机期间可能收到已经在远端完成的抢占，保留释放责任但不得开放新消费任期。
	if c.closing.Load() || ctx.Err() != nil {
		go releaseGuard(ev.guard)
		return
	}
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
			partition:   p,
			operationID: dispo.operationID,
			holder:      ev.guard.Holder(),
			lockKey:     ev.guard.LockKey(),
			fenceKey:    fk,
			round:       round,
			nonce:       nonce,
			counter:     counter,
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
	c.putOwnerCtx(p, ownerCtx{
		holder:  holder,
		counter: counter,
	})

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
		state:        initial,
		guard:        ev.guard,
		workCh:       workCh,
		workerCancel: wcancel,
		workerDone:   workerDone,
		generation:   0,
		stamp:        stamp,
		parkID:       parkID,
	}
	c.workerWG.Add(1)
	go func() {
		defer c.workerWG.Done()
		c.workerLoop(wctx, p, holder, stamp, workCh, workerDone)
	}()
	slots[p] = s
	c.addClaimed(p)

	if initial == stateRecovering {
		c.spawnRecovery(slots, p, 0)
	}
}

// onRecoveryFinished 业务作用: 将有界 PEL 页面交给重投路径，只有明确空扫描才解除历史恢复屏障。
// 参数说明:
//   - slots: 当前持有分区状态表。
//   - ev: 恢复结果及其 generation。
//
// 返回: 无返回值；仅当前恢复代有效，空 PEL 回到可读状态。
func (c *PollCoordinator) onRecoveryFinished(slots map[uint32]*claimSlot, ev event) {
	s, ok := slots[ev.p]
	if !ok || !eventMatchesClaim(s, ev) || s.state != stateRecovering || s.generation != ev.generation {
		return
	}
	s.recoveryActive = false
	if len(ev.ids) == 0 {
		releaseSlot(s)
		s.recoveringPEL = false
		s.retryIDs = nil
		s.state = stateReady
		return
	}
	// 收编到的 PEL 交 RetryBackoff（1s 平滑首投，避免重投风暴）。
	s.recoveringPEL = true
	s.state = stateRetryBackoff
	s.retryIDs = ev.ids
	s.retryAttempt = 0
	s.until = time.Now().Add(time.Second)
}

// onOrphansClaimed 业务作用: 把当前空闲任期发现的孤立 PEL 责任交给重投状态。
// 参数说明:
//   - slots: 当前持有分区状态表。
//   - ev: 孤立消息 ID 与扫描 generation。
//
// 返回: 无返回值；过期或正在执行的任期不接受扫描结果覆盖。
func (c *PollCoordinator) onOrphansClaimed(slots map[uint32]*claimSlot, ev event) {
	if len(ev.ids) == 0 {
		return
	}
	s, ok := slots[ev.p]
	if !ok || !eventMatchesClaim(s, ev) {
		return
	}
	if (s.state == stateReady || s.state == stateBackoff) && s.generation == ev.generation {
		// 扫描事件的预留在归约后仍须覆盖重投等待，不能在收到事件时提前归还。
		if s.reservation != nil {
			return
		}
		s.reservation = ev.reservation.retain()
		// 孤立页并不代表全部历史责任，处理完后继续恢复，避免余下 PEL 被新流量越过。
		s.recoveringPEL = true
		s.state = stateRetryBackoff
		s.retryIDs = ev.ids
		s.retryAttempt = 0
		s.until = time.Now().Add(time.Second)
	}
}

// onReleaseExcess 业务作用: 从可安全迁移的分区中让出超额配额。
// 参数说明:
//   - slots: 当前持有分区状态表。
//   - ev: 本轮需要让出的数量。
//
// 返回: 无返回值；撤准入并请求释放，远端未确认的 guard 仍在整体停机责任中。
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
		releaseSlot(s)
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

// onParkResolved 业务作用: 将已解除隔离的当前分区重新纳入 PEL 恢复。
// 参数说明:
//   - slots: 当前持有分区状态表。
//   - ev: 已落盘的管理转换通知。
//
// 返回: 无返回值；关闭或状态不符时不开放新恢复任务。
func (c *PollCoordinator) onParkResolved(slots map[uint32]*claimSlot, ev event) {
	// 管理转换已落盘，但消费已进入排干；后续恢复交给下一次运行时接管。
	if c.closing.Load() {
		return
	}
	// resume/drop/dlq 完成后**不直接 Ready**：先 Recovering 收编当前 PEL（含 retryable 子集），收编完才 Ready。
	s, ok := slots[ev.p]
	if !ok || !eventMatchesClaim(s, ev) || s.state != stateParked {
		return
	}
	s.generation++
	s.retryAttempt = 0
	s.state = stateRecovering
	c.spawnRecovery(slots, ev.p, s.generation)
}

// spawnRecovery 业务作用: 登记并启动当前分区的 PEL 接管任务，保留被替换任务的退出责任。
// 参数说明:
//   - slots: 当前持有分区状态表。
//   - p: 待恢复的分区。
//   - generation: 本轮恢复结果绑定的状态代际。
//
// 返回: 无返回值；关闭时不启动，成功扫描通过事件移交结果，取消时保留远端 PEL。
func (c *PollCoordinator) spawnRecovery(slots map[uint32]*claimSlot, p uint32, generation uint64) {
	if c.closing.Load() {
		return
	}
	s := slots[p]
	if s == nil {
		return // 防御：分区无 slot（理论不可达——各调用点已确保 slot 存在）；避免下方 nil 解引用 panic
	}
	if s.recoveryActive || !c.reserveSlot(s) {
		return
	}
	s.recoveryActive = true
	s.recoveringPEL = true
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
	holder := s.guard.Holder()
	reservation := s.reservation.retain()
	c.workerWG.Add(1)
	go func() {
		defer c.workerWG.Done()
		defer close(done)
		defer reservation.release()
		ids := c.recoverPEL(rctx, p)
		if rctx.Err() == nil {
			result := reservation.retain()
			select {
			case c.eventCh <- event{
				kind:        evRecoveryFinished,
				p:           p,
				holder:      holder,
				generation:  generation,
				ids:         ids,
				reservation: result,
			}:
			case <-rctx.Done(): // 发送途中被取消（drain/让出）→ 放弃回灌
				result.release()
			}
		}
	}()
}

// continueAfterBatch 业务作用：有界批次结束后保持历史恢复屏障，不把一页完成当作全部 PEL 为空。
// 参数说明：
// - slots：当前任期状态表。
// - p：刚完成确认或处置的分区。
// - slot：本任期的当前状态。
// 返回：普通新消息批次恢复可读；历史批次继续收编下一页，停止期间不启动新的恢复任务。
func (c *PollCoordinator) continueAfterBatch(slots map[uint32]*claimSlot, p uint32, slot *claimSlot) {
	releaseSlot(slot)
	if slot.recoveringPEL && !c.closing.Load() {
		// 页面 ACK 或全部已解决只证明本页完成，下一次明确空扫描才允许读取新记录。
		slot.state = stateRecovering
		slot.generation++
		c.spawnRecovery(slots, p, slot.generation)
		return
	}
	slot.state = stateReady
}

// eventMatchesClaim 业务作用: 将异步结果限制在产生它的具体持有任期，隔离计数相同的后来任期。
// 参数说明:
//   - slot: coordinator 当前管理的分区任期。
//   - ev: 携带原始 holder 的异步事件。
//
// 返回: 非空 holder 与当前 guard 身份完全相同才返回 true；该本地匹配不替代远端 fencing。
func eventMatchesClaim(slot *claimSlot, ev event) bool {
	// 新任期可从相同批次计数开始，必须先匹配不可复用的 holder，才能解释 generation。
	return slot != nil && slot.guard != nil && ev.holder != "" && slot.guard.Holder() == ev.holder
}

// fenceFields 业务作用: 读取本运行时已完成 bootstrap 的 fencing 身份。
// 参数说明: 无。
// 返回: 返回 fence key、round 和 nonce；兼容模式返回空键与零值，不冒充强 fencing。
func (c *PollCoordinator) fenceFields() (string, uint64, string) {
	if c.fenceMeta == nil {
		return "", 0, ""
	}
	return fenceKey(c.layout), c.fenceMeta.round, c.fenceMeta.nonce
}

// releaseGuard 业务作用: 请求已无需持有的 guard 释放，并限制本次等待占用。
// 参数说明:
//   - g: 当前需要收尾的 guard。
//
// 返回: 无返回值；等待超时后 guard 自身继续释放，运行时登记负责最终等待。
func releaseGuard(g *LockGuard) {
	bg, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = g.Unlock(bg)
}
