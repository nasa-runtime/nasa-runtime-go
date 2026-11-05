package partition

import (
	"context"
	"errors"
	"time"
)

var (
	ErrCoordinatorClosed = errors.New("partition: consumer runtime closed")
	ErrLifecycleContext  = errors.New("partition: lifecycle context required")
)

// Shutdown 业务作用: 关闭新消费准入，并等待同一个持续运行的消费排干流程。
// 参数说明:
//   - ctx: 本次等待期限；同时受 DrainTimeoutMs 约束，不取消已受理的成功确认责任。
//
// 返回: nil 证明后台协调、worker、恢复任务、已领取分区 guard 和本节点心跳清理均已收尾。
// 超时返回 context 错误，排干仍继续，可再次等待；发布和直接管理调用仍由其调用方管理生命周期。
func (c *PollCoordinator) Shutdown(ctx context.Context) error {
	if ctx == nil {
		return ErrLifecycleContext
	}
	c.lifecycleMu.Lock()
	if c.shutdownDone == nil {
		// 永久关闭消费准入，之后的 Start 也不能重新开放该运行时。
		c.closing.Store(true)
		c.shutdownDone = make(chan struct{})
		if c.startupCancel != nil {
			c.startupCancel()
		}
		go c.finishShutdown(c.startupDone)
	}
	done := c.shutdownDone
	c.lifecycleMu.Unlock()

	select {
	case <-done:
		return nil
	default:
	}
	duration := time.Duration(c.cfg.DrainTimeoutMs) * time.Millisecond
	if duration <= 0 {
		duration = 5 * time.Second
	}
	wait, cancel := context.WithTimeout(ctx, duration)
	defer cancel()
	select {
	case <-done:
		return nil
	case <-wait.Done():
		return wait.Err()
	}
}

// finishShutdown 业务作用: 按资源依赖持续排干消费责任，不随单个等待者的取消而终止。
// 参数说明:
//   - startupDone: 正在进行的启动事务完成信号；未启动时为空。
//
// 返回: 全部已登记消费责任真实结束后关闭 shutdownDone；远端结果未知时继续保留收尾责任。
func (c *PollCoordinator) finishShutdown(startupDone <-chan struct{}) {
	if startupDone != nil {
		<-startupDone
	}
	// closing 已停止 coordinator 的新读取；先停止后台发起者，再结束 coordinator 的事件入口。
	if c.bgCancel != nil {
		c.bgCancel()
	}
	c.bgWG.Wait()
	if c.cancel != nil {
		c.cancel()
	}
	c.coordWG.Wait()
	// slots 删除不等于业务退出；历史任期与被替换的恢复任务也必须在宿主资源关闭前收尾。
	c.workerWG.Wait()
	// 所有发送者已退出，归还尚未被 coordinator 归约的结果责任，不能依赖 GC 解除预算。
	for {
		select {
		case ev := <-c.eventCh:
			ev.reservation.release()
		default:
			goto eventsDrained
		}
	}
eventsDrained:

	c.guardMu.Lock()
	guards := make([]*LockGuard, 0, len(c.guards))
	for _, guard := range c.guards {
		guards = append(guards, guard)
	}
	c.guardMu.Unlock()
	// 后台与 coordinator 均已退出，不再产生新 guard；尚未归约的 claim 事件也在登记表内。
	for _, guard := range guards {
		_ = guard.Unlock(context.Background())
	}
	c.guardWG.Wait()
	if c.bgCtx != nil {
		for {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			err := c.client.ZRem(ctx, c.layout.Nodes(), c.nodeID).Err()
			cancel()
			if err == nil {
				break
			}
			// 心跳写入者已全部退出，重复删除同一成员不会影响其它节点。
			time.Sleep(500 * time.Millisecond)
		}
	}
	close(c.shutdownDone)
}

// trackGuard 业务作用: 在抢锁成功但尚未移交 coordinator 时登记完整释放责任。
// 参数说明:
//   - guard: 本运行时已领取的有效 guard。
//
// 返回: 无返回值；释放确认后移除登记，避免历史任期持续占用内存。
func (c *PollCoordinator) trackGuard(guard *LockGuard) {
	c.guardMu.Lock()
	if c.guards == nil {
		c.guards = make(map[*lockGuardState]*LockGuard)
	}
	if _, exists := c.guards[guard.state]; exists {
		c.guardMu.Unlock()
		return
	}
	c.guards[guard.state] = guard
	c.guardWG.Add(1)
	c.guardMu.Unlock()
	go func() {
		defer c.guardWG.Done()
		<-guard.state.released
		c.guardMu.Lock()
		delete(c.guards, guard.state)
		c.guardMu.Unlock()
	}()
}

// tryAcquireBatch 业务作用: 将新批次额度取得与停机准入撤销放在同一个决策点。
// 参数说明: 无。
// 返回: 准入开放且额度足够时返回 true；停止或容量耗尽返回 false，不读取或派发新批次。
func (c *PollCoordinator) tryAcquireBatch() bool {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	if c.closing.Load() {
		return false
	}
	return c.budget.TryAcquire(1)
}
