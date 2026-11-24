package nadisc

import (
	"context"
	"errors"
	"sync"
	"time"
)

// run 业务作用：作为该服务唯一查询任务，按实际轮次结果推进间隔或有界退避。
// 参数说明：
// - slot：连接只为该逻辑服务创建一次的观察槽。
// 返回：连接关闭或空闲回收后退出；实际 provider 栈退出前保持任务和并发责任。
func (c *Connection) run(slot *serviceWatch) {
	defer c.finishWatch(slot)
	backoff, delay := c.options.InitialBackoff, time.Duration(0)
	for c.awaitDemand(slot, time.Now().Add(delay)) {
		if c.query(slot) {
			delay, backoff = c.options.PollInterval, c.options.InitialBackoff
			continue
		}
		// 从实际失败结束起算下一轮，避免持续失败立即再打后端或无限延长已有证据。
		delay = backoff
		backoff = min(backoff*2, c.options.MaxBackoff)
	}
}

// awaitDemand 业务作用：等待有消费者且查询节拍到达，或者在无人观察到期后回收原槽。
// 参数说明：
// - slot：本任务独占的服务槽。
// - due：最近一轮完成时冻结的下一次允许查询时刻。
// 返回：在原连接中仍有需求且到点时为 true；失去需求到期或关闭时回收并结束。
func (c *Connection) awaitDemand(slot *serviceWatch, due time.Time) bool {
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return false
		}
		now, next := time.Now(), due
		if slot.borrowers == 0 {
			next = slot.idleSince.Add(c.options.IdleTimeout)
			if !now.Before(next) {
				// 清空资格后才释放服务索引。相同名称的新需求不能沿用旧观察。
				slot.observation.Close()
				delete(c.services, slot.name)
				c.mu.Unlock()
				return false
			}
		} else if !now.Before(due) {
			c.mu.Unlock()
			return true
		}
		c.mu.Unlock()
		timer.Reset(next.Sub(now))
		select {
		case <-c.ctx.Done():
			return false
		case <-slot.wake:
		case <-timer.C:
		}
	}
}

// query 业务作用：用同一轮次预算排队及读取，超时撤销成功资格但不提前归还实际查询槽。
// 参数说明：
// - slot：当前服务和其唯一发布域。
// 返回：完整结果被采用时为 true；超时、撤权或不完整结局更新相应证据后为 false。
func (c *Connection) query(slot *serviceWatch) bool {
	ctx, cancel := context.WithTimeout(c.ctx, c.options.RequestTimeout)
	defer cancel()
	round, err := slot.observation.Begin(ctx)
	if err != nil {
		return false
	}
	notify := sync.OnceFunc(func() {
		c.signalUpdate(slot)
	})
	defer notify()
	stop := context.AfterFunc(ctx, func() {
		if ctx.Err() == context.DeadlineExceeded {
			// 先通知等待者权威读取超时。原 provider 的实际工作退出前继续占用查询额度。
			_ = round.Fail(FailureTemporary)
			notify()
		}
	})
	defer stop()
	select {
	case c.queries <- struct{}{}:
		defer func() {
			<-c.queries
		}()
	case <-ctx.Done():
		_ = round.Fail(FailureTemporary)
		return false
	}
	c.mu.Lock()
	cause := ctx.Err()
	allowed := !c.closed && slot.borrowers > 0 && cause == nil
	c.mu.Unlock()
	if !allowed {
		// 等待额度期间的停机、失去消费者或期限耗尽都阻止新 provider 调用。
		if cause != nil {
			_ = round.Fail(FailureTemporary)
		}
		return false
	}
	snapshot, failure := c.observeProvider(ctx, slot.name)
	if ctx.Err() != nil {
		// 迟到的完整集合不能续期，原 worker 在调用真实返回后才能推进下一轮。
		_ = round.Fail(FailureTemporary)
		return false
	}
	if failure != 0 {
		_ = round.Fail(failure)
		return false
	}
	if err := round.Publish(snapshot.Instances, snapshot.Evidence); err != nil {
		if ctx.Err() != nil {
			_ = round.Fail(FailureTemporary)
		}
		return false
	}
	return true
}

// observeProvider 业务作用：将查询异常限制到既定失败类别，避免任意提供者错误被当作完整证据。
// 参数说明：
// - ctx：该轮共享的查询期限。
// - service：原服务名。
// 返回：成功交付后端数据；权限丢失、数据不全及其它失败分别分类。异常回调不向日志公开内容。
func (c *Connection) observeProvider(ctx context.Context, service string) (snapshot ProviderSnapshot, failure Failure) {
	finished := false
	defer func() {
		if !finished {
			_ = recover()
			snapshot, failure = ProviderSnapshot{}, FailureTemporary
		}
	}()
	data, err := c.provider.Observe(ctx, service)
	switch {
	case err == nil:
		snapshot = data
	case errors.Is(err, ErrAuthority):
		failure = FailureAuthority
	case errors.Is(err, ErrEvidence):
		failure = FailureIncomplete
	default:
		failure = FailureTemporary
	}
	finished = true
	return snapshot, failure
}

// signalUpdate 业务作用：通知等待者重新读取当前状态，旧查询不能唤醒新创建的同名观察。
// 参数说明：
// - slot：取得此次证据的原服务槽。
// 返回：仍持有该槽时关闭当前通知并建立下一轮通知，已退役时无副作用。
func (c *Connection) signalUpdate(slot *serviceWatch) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.services[slot.name] == slot {
		close(slot.updated)
		slot.updated = make(chan struct{})
	}
}

// finishWatch 业务作用：回收已经实际退出的原观察，并在最后一个任务退出后确认连接关闭。
// 参数说明：
// - slot：刚退出的实际服务任务所持原槽。
// 返回：独立候选资格、等待者和工作配额全部收回。其它同名新槽保持独立。
func (c *Connection) finishWatch(slot *serviceWatch) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.services[slot.name] == slot {
		// 异常退出或连接关闭都必须撤权并唤醒原等待者。
		slot.observation.Close()
		delete(c.services, slot.name)
		close(slot.updated)
	}
	c.workers--
	if c.closed && c.workers == 0 {
		close(c.done)
	}
}
