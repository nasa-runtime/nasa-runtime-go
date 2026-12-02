package nadisc

import (
	"context"
	"errors"
)

type changeWait struct {
	cancel         context.CancelFunc
	done           chan Failure
	demandRevision uint64
	superseded     bool
}

// startChangeWait 业务作用：在完整快照发布后为同一服务启动可选等待，长调用占用独立实际额度。
// 参数说明：
// - slot：独占原服务观察的实际工作槽。
// - cursor：刚发布的服务快照返还的原等待游标。
// 返回：有需求、无旧等待且取得独立额度时启动一次等待，其它情况保留正常周期回读。
func (c *Connection) startChangeWait(slot *serviceWatch, cursor string) {
	if c.changeLimit == 0 || cursor == "" || len(cursor) > 4096 || slot.pending != nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.admissionClosed() || slot.borrowers == 0 {
		return
	}
	if cap(c.watches)-len(c.watches) < c.changeWidth {
		// 必须同时取得全部流额度，避免预占部分额度却阻塞短读取或同一服务的进展。
		return
	}
	if c.shared != nil {
		width := int64(c.changeWidth)
		if !c.shared.watches.TryAcquire(width) {
			return
		}
		if !c.shared.transport.TryAcquire(width) {
			c.shared.watches.Release(width)
			return
		}
	}
	for range c.changeWidth {
		c.watches <- struct{}{}
	}
	ctx, cancel := context.WithTimeout(c.ctx, c.changeLimit)
	pending := &changeWait{
		cancel:         cancel,
		done:           make(chan Failure, 1),
		demandRevision: slot.demandRevision,
	}
	slot.pending, slot.cancelWatch = pending, cancel
	go c.waitChanges(ctx, slot.name, cursor, pending.done)
}

// waitChanges 业务作用：保持一次已受理的实际长查询责任，直至后端退出后才交还额度。
// 参数说明：
// - ctx：整个远端等待的本地预算。
// - service：原快照的服务名。
// - cursor：原快照的等待游标。
// - done：仅原服务 worker 读取的完成通知。
// 返回：实际 provider 退出后移交稳定结局，异常回调材料不会进入诊断。
func (c *Connection) waitChanges(ctx context.Context, service, cursor string, done chan<- Failure) {
	failure := FailureTemporary
	defer func() {
		_ = recover()
		if c.shared != nil {
			width := int64(c.changeWidth)
			c.shared.transport.Release(width)
			c.shared.watches.Release(width)
		}
		for range c.changeWidth {
			<-c.watches
		}
		done <- failure
	}()
	if ctx.Err() != nil {
		return
	}
	err := c.change.AwaitChanges(ctx, service, cursor)
	if ctx.Err() != nil {
		return
	}
	switch {
	case err == nil:
		failure = 0
	case errors.Is(err, ErrAuthority):
		failure = FailureAuthority
	case errors.Is(err, ErrEvidence):
		failure = FailureIncomplete
	}
}

// consumeChangeWait 业务作用：只接受对应当前需求的等待结局；成功仅安排回读，失败可撤回原证据。
// 参数说明：
// - slot：当前领回真实等待结局的服务槽。
// - failure：等待来源的分类错误，零值表示取得通知。
// 返回：本次真实结局仍有权影响轮询时为 true。失效通知没有可见副作用。
func (c *Connection) consumeChangeWait(slot *serviceWatch, failure Failure) bool {
	pending := slot.pending
	pending.cancel()
	slot.pending = nil
	c.mu.Lock()
	defer c.mu.Unlock()
	slot.cancelWatch = nil
	if c.admissionClosed() || slot.borrowers == 0 || pending.superseded || pending.demandRevision != slot.demandRevision {
		return false
	}
	if failure != 0 {
		// 失权或临时错误按原观察的失败策略裁决；从不从通知刷新有效期或候选集合。
		round, err := slot.observation.Begin(c.ctx)
		if err == nil {
			_ = round.Fail(failure)
			close(slot.updated)
			slot.updated = make(chan struct{})
		}
	}
	return true
}

// finishChangeWait 业务作用：关闭时保留对已开始阻塞读取的真实退出责任。
// 参数说明：
// - slot：正在退出的原服务工作槽。
// 返回：存在原长调用时等待它实际退出，然后由父任务释放服务槽。
func (c *Connection) finishChangeWait(slot *serviceWatch) {
	if pending := slot.pending; pending != nil {
		pending.cancel()
		<-pending.done
	}
}

// clearIdleEvidence 业务作用：在不重复开启原服务长等待的前提下使超过空闲时限的候选失权。
// 参数说明：
// - slot：原服务槽，调用方持有连接锁。
// 返回：首次到期时使原候选失效，仍可为后续真正的新需求提交完整读取。
func (c *Connection) clearIdleEvidence(slot *serviceWatch) {
	if !slot.idleCleared {
		// 旧请求未实际退出也不能延长空闲证据，新消费者须重新获取完整一致结果。
		_ = slot.observation.AdvanceGeneration()
		slot.idleCleared = true
	}
}
