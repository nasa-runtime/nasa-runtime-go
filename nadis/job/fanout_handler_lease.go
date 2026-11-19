package job

import (
	"context"
	"sync/atomic"
	"time"
)

type fanoutLeaseSupervision struct {
	call     *fanoutHandlerCall
	parent   context.Context
	business context.Context
	done     chan struct{}
	failed   atomic.Bool
}

type fanoutLeaseReply struct {
	result *FanoutRenewResult
	err    error
}

// newFanoutLeaseSupervision 业务作用：为已完成领取和载荷准备的原物理责任安装串行续租，不转交或复制owner。
// 参数说明：
// - call：已持完整容量、原私有登记及真实attempt的唯一调用。
// - parent：原上下文值及父节点责任，内部续租不沿业务取消提前丢弃控制责任。
// - business：定义时限及caller取消链，结束时停止新的续租预约。
// 返回：有界监督者；完成及容量释放前必须取得done，底层调用和日志退出才算本次续租结束。
func newFanoutLeaseSupervision(call *fanoutHandlerCall, parent, business context.Context) *fanoutLeaseSupervision {
	s := &fanoutLeaseSupervision{
		call:     call,
		parent:   parent,
		business: business,
		done:     make(chan struct{}),
	}
	go s.run()
	return s
}

// run 业务作用：按真实续租返回重新安排周期，独立旧窗口监督持续约束在途命令及阻塞输出。
// 参数说明: 无。
// 返回：业务结束且唯一在途续租的I/O、defer及日志全部退出后结束；异常展开同样先保护并等待真实责任。
func (s *fanoutLeaseSupervision) run() {
	defer close(s.done)
	var pending <-chan fanoutLeaseReply
	var cancel context.CancelFunc
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			// 监督异常不能把已发命令变成无人承担的责任，先关闭业务再取消等待并取得实际退出通知。
			s.call.stopAuthority()
			if cancel != nil {
				cancel()
			}
			if pending != nil {
				<-pending
			}
			s.reportFailure()
		}
	}()
	interval := time.Duration(s.call.executor.catalog.profile.description.Config.LeaseRenewMillis) * time.Millisecond
	next := time.Now().Add(interval)
	stopping := false
	businessDone := s.business.Done()
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		if s.business.Err() != nil {
			stopping, businessDone = true, nil
		}
		if s.call.renewCancelled.Load() {
			stopping = true
		}
		if s.call.authorityError() != nil {
			// 真正失权先撤回业务和完成权，取消RPC只改变等待意图，不解除真实Source或容量。
			s.call.stopAuthority()
			stopping = true
			if cancel != nil {
				cancel()
			}
		}
		if stopping && pending == nil {
			completed = true
			return
		}
		node, lease := s.call.currentFanoutDeadlines()
		delay := min(50*time.Millisecond, time.Until(node), time.Until(lease))
		if !stopping && pending == nil {
			delay = min(delay, time.Until(next))
		}
		if s.call.failed.Load() {
			delay = 50 * time.Millisecond
		}
		timer.Reset(max(delay, time.Nanosecond))
		select {
		case <-businessDone:
			// 正常返回及协作取消只停止新续租，已预约的调用必须实际退出才能与Finish交接。
			stopping, businessDone = true, nil
		case reply := <-pending:
			pending = nil
			cancel()
			cancel = nil
			if reply.err != nil {
				if reply.err == ErrFanoutAttemptCancelled && reply.result != nil && reply.result.description.CancellationRequested && s.call.authorityError() == nil {
					s.call.renewCancelled.Store(true)
					s.call.cancel(ErrFanoutAttemptCancelled)
				} else {
					s.call.stopAuthority()
					s.reportFailure()
				}
				stopping = true
			} else {
				// 不补发在网络或确认日志期间积压的时刻，下一周期只从这次真实完成重新计时。
				next = time.Now().Add(interval)
			}
		case <-timer.C:
			if stopping || pending != nil || time.Now().Before(next) || s.business.Err() != nil || s.call.authorityError() != nil {
				continue
			}
			rpc, stop := s.call.rpcContext(context.WithoutCancel(s.parent))
			cancel = stop
			result := make(chan fanoutLeaseReply, 1)
			pending = result
			go renewManagedFanout(s.call.owner, rpc, result)
		}
	}
}

// reportFailure 业务作用：在已关闭权威及保留物理账之后报告一次有限续租失败。
// 参数说明: 无。
// 返回：无；输出属于监督者真实责任，可能阻塞但独立业务监督仍持续检查旧窗口。
func (s *fanoutLeaseSupervision) reportFailure() {
	if s.failed.CompareAndSwap(false, true) {
		s.call.executor.observeFanoutHandlerFailure(ErrFanoutHandlerRenewal)
	}
}

// renewManagedFanout 业务作用：隔离唯一真实续租调用，所有异常及正常defer退出后才交付有界完成通知。
// 参数说明：
// - owner：本次原物理分片的唯一真实attempt。
// - ctx：裁剪到旧节点、旧lease及30秒的内部预算。
// - done：监督者持续承担的唯一返回通道，不因业务取消被遗弃。
// 返回：无；panic及Goexit交付固定失败，不格式化异常或重发命令。
func renewManagedFanout(owner *FanoutAttempt, ctx context.Context, done chan<- fanoutLeaseReply) {
	reply := fanoutLeaseReply{
		err: ErrFanoutHandlerRenewal,
	}
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			reply = fanoutLeaseReply{
				err: ErrFanoutHandlerRenewal,
			}
		}
		done <- reply
	}()
	reply.result, reply.err = owner.Renew(ctx)
	completed = true
}

// currentFanoutDeadlines 业务作用：仅从原私有Registry及owner已发布状态读取动态截止，不采用历史或尚在日志中的回执。
// 参数说明: 无。
// 返回：实际已确认节点与attempt的单调截止；不持有两个控制锁，不从接收时刻重建预算。
func (c *fanoutHandlerCall) currentFanoutDeadlines() (node, lease time.Time) {
	registry := c.executor.catalog.registry
	registry.mu.Lock()
	node = registry.authorityStarted.Add(registry.authorityBudget)
	registry.mu.Unlock()
	if c.owner != nil {
		owner := c.owner.state
		owner.mu.Lock()
		lease = owner.authorityStarted.Add(owner.budget)
		owner.mu.Unlock()
	}
	return node, lease
}

// joinRenewal 业务作用：在单次完成及容量释放前等待唯一续租监督和所有已发命令的真实退出。
// 参数说明: 无。
// 返回：全部续租I/O、defer及日志结束后返回；没有自动监督时无操作，不清除任何未决责任。
func (c *fanoutHandlerCall) joinRenewal() {
	if c.supervision != nil {
		<-c.supervision.done
	}
}

// observeFanoutHandlerRenewal 业务作用：在原Raw或本地续租诊断前区分完整协作取消与真正失权，并同步关闭相应业务门禁。
// 参数说明：
// - ctx：本执行器内部续租RPC的私有责任上下文。
// - result：同次完整持久回执或nil，不接受公开投影恢复。
// - failure：原owner已经解释的固定失败或nil。
// 返回：无；完整取消不扩大旧权威，真正失权保留独立物理及父节点责任，不伪造Raw Unknown。
func observeFanoutHandlerRenewal(ctx context.Context, result *FanoutRenewResult, failure error) {
	if ctx == nil {
		return
	}
	call, _ := ctx.Value(fanoutHandlerWorkKey{}).(*fanoutHandlerCall)
	if call == nil || !call.dynamic {
		return
	}
	if result != nil && result.description.CancellationRequested && call.authorityError() == nil {
		// 持久取消只撤回业务意图，仍活的旧权威留给真实退出后的CANCELLED收口。
		call.renewCancelled.Store(true)
		call.cancel(ErrFanoutAttemptCancelled)
		return
	}
	if failure != nil || call.authorityError() != nil {
		call.stopAuthority()
	}
}
