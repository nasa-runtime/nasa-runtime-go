package partition

import (
	"context"
	"time"
)

// coordinatorLoop 业务作用: 串行调度分区读取和结果归约，在关闭准入后持续排干已受理批次。
// 参数说明:
//   - ctx: 后台发起者退出后的最终排干信号。
//
// 返回: 全部当前批次收尾及分区资源释放后结束；历史任务由独立登记继续等待。
func (c *PollCoordinator) coordinatorLoop(ctx context.Context) {
	defer c.coordWG.Done()
	slots := make(map[uint32]*claimSlot)
	pollTimeout := time.Duration(maxU64(c.cfg.PollTimeoutMs, 1)) * time.Millisecond

	var shutdownAck chan struct{}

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

		// 失权检测同样覆盖排干期，不能为等待业务完成而继续沿用被撤销的任期。
		for p, s := range slots {
			if s.guard != nil && s.guard.isLost() {
				c.removeLostSlot(slots, p, s)
			}
		}
		if c.closing.Load() || ctx.Err() != nil {
			inflight := 0
			for _, s := range slots {
				if s.state == stateInFlight {
					inflight++
				}
			}
			// ctx 仅在后台发起者退出后取消；已有成功确认完成前不释放当前持有任期。
			if inflight == 0 && ctx.Err() != nil {
				c.drainAndExit(slots, shutdownAck)
				return
			}
			select {
			case ev := <-c.eventCh:
				c.handleEvent(ctx, slots, ev, &shutdownAck)
			case <-time.After(50 * time.Millisecond):
			}
			continue
		}

		// 发布 sweep 票据，只允许扫描当前空闲任期。
		tickets := make([]sweepTicket, 0, len(slots))
		for p, s := range slots {
			if s.state == stateReady || s.state == stateBackoff {
				tickets = append(tickets, sweepTicket{
					p:          p,
					holder:     s.guard.Holder(),
					generation: s.generation,
				})
			}
		}
		c.sweepableMu.Lock()
		c.sweepable = tickets
		c.sweepableMu.Unlock()

		// ── 3. RetryBackoff 到期：先拿 permit，再走 PEL 精确重投 ──
		now := time.Now()
		for p, s := range slots {
			if s.state == stateRecovering && !s.recoveryActive {
				c.spawnRecovery(slots, p, s.generation)
			}
			if s.state == stateRetryBackoff && !s.until.After(now) {
				if !c.reserveSlot(s) {
					continue
				}
				if !c.tryAcquireBatch() {
					continue // 拿不到 permit → 保持 RetryBackoff
				}
				c.retryRedeliver(ctx, slots, p, func() {
					c.budget.Release(1)
				})
			}
		}

		// ── 4. Ready 且拿到 permit 的分区 → 合批 NOBLOCK XREADGROUP ──
		var polled []polledSlot
		for p, s := range slots {
			if s.state == stateReady {
				if !c.tryAcquireBatch() {
					break // 预算耗尽：其余 Ready 保持原状，消息留 Redis（SkipPoll）
				}
				if !c.reserveSlot(s) {
					c.budget.Release(1)
					continue
				}
				polled = append(polled, polledSlot{
					p:           p,
					reservation: s.reservation.retain(),
					release: func() {
						c.budget.Release(1)
					},
				})
			}
		}
		if len(polled) > 0 {
			c.pollAndDispatch(ctx, slots, polled)
		}

		// ── 5. 等待：事件 / 最近 Backoff 到期 / poll_timeout ──
		nextDeadline := now.Add(pollTimeout)
		for _, s := range slots {
			if s.state == stateBackoff || s.state == stateRetryBackoff {
				if s.until.After(now) && s.until.Before(nextDeadline) {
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
	p           uint32
	release     func()
	reservation *budgetLease
}

// removeLostSlot 业务作用: 撤下失权分区并取消其 worker 与恢复任务。
// 参数说明:
//   - slots: 当前持有分区状态表。
//   - p: 已失权分区。
//   - s: 该任期状态与 guard。
//
// 返回: 无返回值；从当前表移除不删除独立退出责任，条件释放不会影响新 holder。
func (c *PollCoordinator) removeLostSlot(slots map[uint32]*claimSlot, p uint32, s *claimSlot) {
	releaseSlot(s)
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

// drainAndExit 业务作用: 在不再受理批次后，等待当前任期任务真实退出并确认释放锁。
// 参数说明:
//   - slots: 需要收尾的当前分区状态表。
//   - shutdownAck: 可选的完成通知。
//
// 返回: 无返回值；收尾完成后清空当前观测并发送通知，不受某次调用等待期限影响。
func (c *PollCoordinator) drainAndExit(slots map[uint32]*claimSlot, shutdownAck chan struct{}) {
	c.clearOwnerCtx()
	type pending struct {
		p    uint32
		slot *claimSlot
	}
	var ps []pending
	for p, s := range slots {
		releaseSlot(s)
		if s.workerCancel != nil {
			s.workerCancel()
		}
		if s.recoveryCancel != nil {
			s.recoveryCancel()
		}
		ps = append(ps, pending{
			p:    p,
			slot: s,
		})
		delete(slots, p)
	}
	// 等待真实退出，调用者的等待期限不缩短内部责任，更不能提前释放仍被业务使用的锁。
	for _, x := range ps {
		if x.slot.workerDone != nil {
			<-x.slot.workerDone
		}
		if x.slot.recoveryDone != nil {
			<-x.slot.recoveryDone
		}
	}
	for _, x := range ps {
		_ = x.slot.guard.Unlock(context.Background())
	}
	c.clearClaimed()
	if shutdownAck != nil {
		close(shutdownAck)
	}
}

// waitChan 业务作用: 为配额让出路径提供有限等待，不把等待超时作为真实退出证明。
// 参数说明:
//   - ch: 实际任务退出信号。
//   - deadline: 本次等待截止时刻。
//
// 返回: 无返回值；信号关闭、期限到达或空信号均结束本次等待，最终责任另行登记。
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

// maxU64 业务作用: 为运行参数提供非零周期下界。
// 参数说明:
//   - a: 配置值。
//   - b: 允许的最小值。
//
// 返回: 返回两值中较大者，不改变已冻结配置。
func maxU64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
