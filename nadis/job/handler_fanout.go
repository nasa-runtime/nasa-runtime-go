package job

import (
	"context"
	"log/slog"
)

// prepareFanoutRoot 业务作用：为受管业务的派生准备调用保留真实责任，父Handler返回不能抢先提交普通完成或归还容量。
// 参数说明：
// - ctx：业务提供的有界调用预算，不允许移除原业务取消与节点截止。
// - snapshot：与原执行来源一致的冻结目标快照。
// 返回：持久准备事实或固定错误；仅受理一次在途准备，业务退出后永久拒绝，不启动额外准备协程。
func (g *handlerExecutionGuard) prepareFanoutRoot(ctx context.Context, snapshot *ClusterSnapshot) (*FanoutRootPrepareResult, error) {
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	if err := g.checkpoint(); err != nil {
		return nil, err
	}
	g.mu.Lock()
	if g.closed || g.ctx.Err() != nil {
		g.mu.Unlock()
		return nil, ErrRunAttemptStopped
	}
	if g.controlDone != nil {
		g.mu.Unlock()
		return nil, ErrRunAttemptBusy
	}
	g.controlDone = make(chan struct{})
	done := g.controlDone
	call := g.call
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		close(done)
		g.controlDone = nil
		g.mu.Unlock()
	}()
	rpc, cancel := call.rpcContext(ctx)
	stop := context.AfterFunc(g.ctx, cancel)
	defer stop()
	defer cancel()
	return (&RunAttempt{state: g.owner}).prepareFanoutRoot(rpc, snapshot, func(unknown bool) {
		if unknown {
			s := call.executor
			s.mu.Lock()
			// 未知根可能已移交，先关闭共同准入并登记唯一待核对身份，不能等低层日志或Handler返回。
			if s.admission != nil {
				s.admission.unsettled.Store(true)
			}
			s.admission.close()
			s.stopped = true
			if !s.runs[call.key] {
				s.runs[call.key] = true
				s.unsettled++
			}
			s.mu.Unlock()
		}
		call.cancel(ErrRunAttemptTransferred)
	})
}

// closeAndWait 业务作用：关闭保存Execution的派生控制入口，并等待已经受理的准备命令、观察与日志真实结束。
// 参数说明: 无。
// 返回：全部控制责任退出；不从业务取消推断网络退出，重复调用安全，结束后不再保留原Handler调用对象。
func (g *handlerExecutionGuard) closeAndWait() {
	g.mu.Lock()
	g.closed = true
	done := g.controlDone
	g.mu.Unlock()
	if done != nil {
		<-done
	}
	g.mu.Lock()
	g.call = nil
	g.mu.Unlock()
}

// fanoutTransfer 业务作用：从原owner读取已移交事实，使普通完成出口不能覆盖Fanout创建等待。
// 参数说明: 无。
// 返回：已移交、是否未知及原完整回执；结果仅在控制调用真实退出后用于最终交付，不重新授予普通执行权。
func (c *handlerCall) fanoutTransfer() (bool, bool, *FanoutRootPrepareResult) {
	if c.owner == nil {
		return false, false, nil
	}
	s := c.owner.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fanoutTransferred, s.fanoutUnknown, s.fanoutPrepared
}

// completeFanoutTransfer 业务作用：在业务及控制调用真实返回后交付已移交事实，普通Outcome不参与持久收口。
// 参数说明：
// - result：本次执行已经取得的领取事实，追加准备回执而不伪造普通Finish。
// 返回：已知移交时nil；未知保留待核对责任及固定错误，不自动重发、创建Fanout桶或清理持久等待索引。
func (c *handlerCall) completeFanoutTransfer(result *HandlerExecutionResult) error {
	_, unknown, prepared := c.fanoutTransfer()
	result.FanoutPrepare = prepared
	result.TransferredToFanout = true
	result.Outcome = nil
	if unknown {
		c.unsettled = true
		return ErrFanoutRootPrepareUnknown
	}
	c.claimed = false
	c.executor.logHandlerEvent(slog.LevelInfo, "RedisJob handler authority transferred to fanout", "fanout_prepared", 0, 0)
	return nil
}
