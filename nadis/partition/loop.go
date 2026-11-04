package partition

import (
	"context"
	"time"
)

// loop.go —— coordinator 调度主循环 + 事件归约（对照 Rust runtime/coordinator.rs）。
//
// coordinator 是单 goroutine（独占写 slots），只做调度/poll/demux，不 await 业务（业务在 worker
// goroutine）。无强杀：停机/让出/失锁时取消 worker 的 ctx + 等其退出（drain deadline 内），
// 超 deadline 不强杀、靠锁 lease + 周期再平衡兜底。

// coordinatorLoop 调度主循环。
func (c *PollCoordinator) coordinatorLoop(ctx context.Context) {
	defer c.coordWG.Done()
	slots := make(map[uint32]*claimSlot)
	pollTimeout := time.Duration(maxU64(c.cfg.PollTimeoutMs, 1)) * time.Millisecond

	var shutdownAck chan struct{}
	var drainDeadline time.Time
	var drainDeadlineSet bool

	for {
		// ── 1. 排干积压事件（非阻塞）──
		for {
			select {
			case ev := <-c.eventCh:
				c.handleEvent(ctx, slots, ev, &shutdownAck)
				continue
			default:
			}
			break
		}

		// ── 2. 停机 drain：等全部 InFlight 归零 / drain_timeout 到期后退出 ──
		if ctx.Err() != nil {
			if !drainDeadlineSet {
				drainDeadline = time.Now().Add(time.Duration(c.cfg.DrainTimeoutMs) * time.Millisecond)
				drainDeadlineSet = true
			}
			inflight := 0
			for _, s := range slots {
				if s.state == stateInFlight {
					inflight++
				}
			}
			timedOut := time.Now().After(drainDeadline)
			if inflight == 0 || timedOut {
				c.drainAndExit(slots, shutdownAck, drainDeadline)
				return
			}
			// 还有在途且未到 deadline：等事件或 deadline。
			select {
			case ev := <-c.eventCh:
				c.handleEvent(ctx, slots, ev, &shutdownAck)
			case <-time.After(time.Until(drainDeadline)):
			}
			continue
		}

		// ── 2.5 丢锁检测：看门狗判定锁丢失 → 立即移除 Claim、停一切 poll ──
		for p, s := range slots {
			if s.guard != nil && s.guard.isLost() {
				c.removeLostSlot(slots, p, s)
			}
		}

		// ── 2.7 发布 sweep 票据（只列 Ready/Backoff + generation）──
		tickets := make([]sweepTicket, 0, len(slots))
		for p, s := range slots {
			if s.state == stateReady || s.state == stateBackoff {
				tickets = append(tickets, sweepTicket{p: p, generation: s.generation})
			}
		}
		c.sweepableMu.Lock()
		c.sweepable = tickets
		c.sweepableMu.Unlock()

		// ── 3. RetryBackoff 到期：先拿 permit，再走 PEL 精确重投 ──
		now := time.Now()
		for p, s := range slots {
			if s.state == stateRetryBackoff && !s.until.After(now) {
				if !c.budget.TryAcquire(1) {
					continue // 拿不到 permit → 保持 RetryBackoff
				}
				c.retryRedeliver(ctx, slots, p, func() { c.budget.Release(1) })
			}
		}

		// ── 4. Ready 且拿到 permit 的分区 → 合批 NOBLOCK XREADGROUP ──
		var polled []polledSlot
		for p, s := range slots {
			if s.state == stateReady {
				if !c.budget.TryAcquire(1) {
					break // 预算耗尽：其余 Ready 保持原状，消息留 Redis（SkipPoll）
				}
				polled = append(polled, polledSlot{p: p, release: func() { c.budget.Release(1) }})
			}
		}
		if len(polled) > 0 {
			c.pollAndDispatch(ctx, slots, polled)
		}

		// ── 5. 等待：事件 / 最近 Backoff 到期 / poll_timeout ──
		nextDeadline := now.Add(pollTimeout)
		for _, s := range slots {
			if s.state == stateBackoff || s.state == stateRetryBackoff {
				if s.until.Before(nextDeadline) {
					nextDeadline = s.until
				}
			}
		}
		wait := time.Until(nextDeadline)
		if wait < 0 {
			wait = 0
		}
		timer := time.NewTimer(wait)
		select {
		case ev := <-c.eventCh:
			timer.Stop()
			c.handleEvent(ctx, slots, ev, &shutdownAck)
		case <-timer.C:
			// 冷流到期：Backoff 翻回 Ready。
			now2 := time.Now()
			for _, s := range slots {
				if s.state == stateBackoff && !s.until.After(now2) {
					s.state = stateReady
				}
			}
		case <-ctx.Done():
			timer.Stop()
		}
	}
}

// polledSlot 本轮拉取的分区 + 其 permit 归还函数。
type polledSlot struct {
	p       uint32
	release func()
}

// removeLostSlot 失锁分区移除（取消 worker/recovery，撤 owner 凭据；不等退出，best-effort）。
func (c *PollCoordinator) removeLostSlot(slots map[uint32]*claimSlot, p uint32, s *claimSlot) {
	delete(slots, p)
	if s.workerCancel != nil {
		s.workerCancel()
	}
	if s.recoveryCancel != nil {
		s.recoveryCancel()
	}
	c.removeOwnerCtx(p)
	// 锁已丢：best-effort 释放（多半已被他人持有/过期）。
	go func() {
		bg, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = s.guard.Unlock(bg)
	}()
	c.removeClaimed(p)
}

// drainAndExit 停机清理：取消全部 worker → deadline 内等退出 → 逐分区 unlock → 回 ack。
func (c *PollCoordinator) drainAndExit(slots map[uint32]*claimSlot, shutdownAck chan struct{}, deadline time.Time) {
	c.clearOwnerCtx()
	type pending struct {
		p    uint32
		slot *claimSlot
	}
	var ps []pending
	for p, s := range slots {
		if s.workerCancel != nil {
			s.workerCancel()
		}
		if s.recoveryCancel != nil {
			s.recoveryCancel()
		}
		ps = append(ps, pending{p: p, slot: s})
		delete(slots, p)
	}
	// deadline 内等 worker/recovery 退出（不强杀；超时则跳过等待，靠 ctx 取消让其自行退出）。
	for _, x := range ps {
		waitChan(x.slot.workerDone, deadline)
		waitChan(x.slot.recoveryDone, deadline)
	}
	// 逐分区 unlock（剩余预算内）。
	for _, x := range ps {
		bg, cancel := context.WithDeadline(context.Background(), deadline)
		_ = x.slot.guard.Unlock(bg)
		cancel()
	}
	c.clearClaimed()
	if shutdownAck != nil {
		close(shutdownAck)
	}
}

// waitChan 等 ch 关闭，最多到 deadline（ch 为 nil 立即返回）。
func waitChan(ch chan struct{}, deadline time.Time) {
	if ch == nil {
		return
	}
	d := time.Until(deadline)
	if d < 0 {
		d = 0
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ch:
	case <-t.C:
	}
}

func maxU64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
